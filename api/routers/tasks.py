"""Persistent task management, account sessions, proxy inventory and database results."""

import asyncio
import hmac
import json
import os
from typing import Literal, Optional
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from pydantic import BaseModel, Field, ConfigDict
from fastapi.responses import FileResponse, StreamingResponse, Response
from sqlalchemy import select, func

from api.schemas.tasks import (
    AccountCreateRequest,
    AccountUpdateRequest,
    AccountResponse,
    AssignAccountRequest,
    TaskCreateRequest,
    TaskUpdateRequest,
    TaskPolicyPatch,
    KeywordPreview,
    ScheduleAction,
    TaskResponse,
    TaskListResponse,
    ProxyPoolCreateRequest,
    ProxyPoolUpdateRequest,
    RecordSelectionRequest,
    RecordDeleteRequest,
    SwitchAccountRequest,
    RiskReviewRequest,
    LeadReviewRequest,
    SourceRequest,
)
from api.services import account_lifecycle, collection_diagnostics, lead_review, proxy_service, source_control, task_results
from api.services.task_service import get_task_service, find_qr
from api.services.task_store import active_account_sessions, public
from api.services.secrets import encrypt_secret
from config.capabilities import capabilities, PLATFORMS
from database import task_models as m
from database.bird_classification import Category, Reward
from api.services import bird_governance, governance_monitor

router = APIRouter(prefix="/tasks", tags=["tasks"])
accounts_router = APIRouter(prefix="/accounts", tags=["accounts"])
proxy_router = APIRouter(prefix="/proxy-pools", tags=["proxy-pools"])
capabilities_router = APIRouter(tags=["configuration and results"])
service = get_task_service()
repo = service.repo
Kind = Literal["content", "comments"]
Platform = Literal["xhs", "dy", "tieba", "wb"]
ResultPlatform = Literal["xhs", "dy", "tieba", "wb", "bili", "ks", "zhihu"]
ResultKind = Literal["content", "comments", "dynamics"]
LeadPlatform = Literal["xhs", "dy", "wb"]
LeadStatus = Literal["pending", "review", "verified", "resolved", "dismissed", "withdrawn"]
Action = Literal["start", "pause", "resume", "stop", "retry", "reset", "run"]
Purpose = Literal["crawl", "login", "health"]


async def checked(result):
    try:
        return await result
    except KeyError:
        raise HTTPException(404, "记录不存在") from None
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from None


@router.get("", response_model=TaskListResponse)
async def list_tasks(
    status: Optional[str] = None,
    platform: Optional[str] = None,
    purpose: Optional[Purpose] = None,
    keyword: Optional[str] = Query(None, max_length=255),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
):
    items, total = await repo.list_tasks(
        status=status, platform=platform, keyword=keyword, purpose=purpose, limit=limit, offset=offset
    )
    return dict(items=items, total=total, limit=limit, offset=offset)


@router.post("", response_model=TaskResponse, status_code=201)
async def create_task(request: TaskCreateRequest):
    return await checked(service.create(request))


@router.post('/keyword-preview')
async def keyword_preview(request: KeywordPreview):
    try:
        return request.preview()
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None


@router.post('/{task_id}/schedule', response_model=TaskResponse)
async def schedule(task_id: str, request: ScheduleAction):
    return await checked(repo.set_schedule(task_id, request))


@router.get("/summary")
async def task_summary(purpose: Optional[Purpose] = None):
    await repo.ensure_schema()
    filters = [m.CrawlerTask.status != "archived"]
    if purpose:
        filters.append(m.CrawlerTask.purpose == purpose)
    async with repo.sessions() as db:
        counts = dict(
            (
                await db.execute(
                    select(m.CrawlerTask.status, func.count()).where(*filters).group_by(m.CrawlerTask.status)
                )
            ).all()
        )
        blocked = await db.scalar(select(func.count()).select_from(m.CrawlerTask).where(
            *filters,
            m.CrawlerTask.status.in_(("paused", "pausing")),
            m.CrawlerTask.error_code.is_not(None) | (m.CrawlerTask.risk_event_ids_json != "[]")))
    return {
        "total": sum(counts.values()),
        "running": sum(counts.get(s, 0) for s in ("queued", "running", "pausing", "stopping")),
        "completed": counts.get("completed", 0),
        "attention": blocked + sum(counts.get(s, 0) for s in ("awaiting_login", "failed", "interrupted")),
    }


@router.patch("/{task_id}", response_model=TaskResponse)
async def update_task(task_id: str, request: TaskUpdateRequest | TaskPolicyPatch):
    if isinstance(request, TaskPolicyPatch):
        return await checked(repo.update_policy(task_id, request))
    return await checked(service.update(task_id, request))


@router.get("/{task_id}", response_model=TaskResponse)
async def get_task(task_id: str):
    task = await repo.get_task(task_id)
    if not task:
        raise HTTPException(404, "任务不存在")
    return task


@router.delete("/{task_id}/results")
async def delete_task_results(task_id: str):
    from api.services.task_deletion import remove

    return await checked(remove(repo, task_id))


@router.delete("/{task_id}")
async def delete_task(task_id: str, delete_results: bool = False):
    from api.services.task_deletion import remove

    return await checked(remove(repo, task_id, delete_task=True, delete_results=delete_results))


@router.post("/{task_id}/switch-account/login", response_model=TaskResponse)
async def login_before_switch(task_id: str, request: SwitchAccountRequest):
    from api.services.account_switch import start_switch_login
    return await checked(start_switch_login(repo, task_id, request))


@router.post("/{task_id}/switch-account", response_model=TaskResponse)
async def switch_task_account(task_id: str, request: SwitchAccountRequest | AssignAccountRequest):
    from api.services.account_switch import switch_account
    return await checked(switch_account(repo, task_id, request))


@router.post("/{task_id}/{action}", response_model=TaskResponse)
async def control(task_id: str, action: Action):
    return await checked(repo.action(task_id, action))


@router.get("/{task_id}/logs")
async def logs(
    task_id: str, limit: int = Query(500, ge=1, le=1000), after_id: Optional[int] = None
):
    await get_task(task_id)
    return await repo.logs(task_id, limit, after_id)


@router.get("/{task_id}/usage")
async def usage(task_id: str, run_number: Optional[int] = Query(None, ge=0)):
    return await checked(collection_diagnostics.task_usage(repo, task_id, run_number))


@router.get("/{task_id}/usage/history")
async def usage_history(task_id: str, limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0)):
    return await checked(collection_diagnostics.usage_history(repo, task_id, limit, offset))


@router.get("/{task_id}/keyword-yield")
async def keyword_yield(task_id: str, run_number: Optional[int] = Query(None, ge=0)):
    return await checked(lead_review.keyword_yield(repo, task_id, run_number))


@capabilities_router.get("/leads/{platform}/{result_id}/history")
async def lead_history(platform: LeadPlatform, result_id: int):
    return await checked(lead_review.history(repo, platform, result_id))


@capabilities_router.post("/leads/{platform}/{result_id}/review")
async def review_lead(platform: LeadPlatform, result_id: int, request: LeadReviewRequest):
    return await checked(lead_review.review(repo, platform, result_id, request))


@capabilities_router.get("/diagnostics")
async def diagnostics():
    return await collection_diagnostics.overview(repo)


def governance_access(authorization: str = Header(default="")):
    token = os.getenv("BIRD_GOVERNANCE_TOKEN")
    if not token or not hmac.compare_digest(authorization.encode(), f"Bearer {token}".encode()):
        raise HTTPException(403, "需要运营授权")


class GovernanceControl(BaseModel):
    action: Literal["pause", "resume", "retry"]
    operator: str = Field(min_length=1, max_length=64)


class GovernanceReviewDecision(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    platform: ResultPlatform
    kind: ResultKind
    record_id: int = Field(gt=0)
    category: Category
    resolved: bool = False
    reward: Reward | None = None
    updated_at: int | None = None
    source_ts: int | None = None


class GovernanceReviewRequest(BaseModel):
    items: list[GovernanceReviewDecision] = Field(min_length=1, max_length=100)
    operator: str = Field(min_length=1, max_length=64)


@capabilities_router.get("/internal/governance", dependencies=[Depends(governance_access)], include_in_schema=False)
async def governance_status():
    return await governance_monitor.snapshot(repo)


@capabilities_router.post("/internal/governance", dependencies=[Depends(governance_access)], include_in_schema=False)
async def governance_control(command: GovernanceControl):
    await governance_monitor.control(repo, command.action, command.operator)
    return await governance_monitor.snapshot(repo)


@capabilities_router.get("/internal/governance/review-queue", dependencies=[Depends(governance_access)], include_in_schema=False)
async def governance_review_queue(
    platform: ResultPlatform | None = None,
    kind: ResultKind | None = None,
    error_code: str | None = Query(None, max_length=64),
    limit: int = Query(20, ge=1, le=100),
    offset: int = Query(0, ge=0),
):
    return await bird_governance.review_queue(repo, platform, kind, error_code, limit, offset)


@capabilities_router.get("/internal/governance/review-media/{platform}/{kind}/{record_id}/{slot}",
                         dependencies=[Depends(governance_access)], include_in_schema=False)
async def governance_review_media(platform: ResultPlatform, kind: ResultKind, record_id: int, slot: str):
    table = bird_governance.TABLES.get((platform, kind))
    if not table or not (slot == "cover" or slot.startswith("image-")):
        raise HTTPException(404, "媒体不存在")
    async with repo.sessions() as db:
        row = await db.get(table, record_id)
        if not row:
            raise HTTPException(404, "记录不存在")
        if slot == "cover":
            key = getattr(row, "video_preview_key", None)
        else:
            try:
                index = int(slot.removeprefix("image-"))
            except ValueError:
                raise HTTPException(404, "媒体不存在") from None
            try:
                keys = json.loads(getattr(row, "image_object_keys", None) or "[]")
            except (TypeError, ValueError):
                keys = []
            key = keys[index] if isinstance(keys, list) and 0 <= index < len(keys) else None
    if not key:
        raise HTTPException(404, "媒体不存在")
    try:
        from api.services.media_store import read_image
        data, mime = await asyncio.to_thread(read_image, platform, key)
    except Exception as exc:
        from api.services.media_store import STORAGE_ERRORS
        if isinstance(exc, STORAGE_ERRORS):
            raise HTTPException(404, "媒体暂不可用") from None
        raise
    return Response(data, media_type=mime,
                    headers={"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff"})


@capabilities_router.post("/internal/governance/review", dependencies=[Depends(governance_access)], include_in_schema=False)
async def governance_review(request: GovernanceReviewRequest):
    return await bird_governance.review_batch(
        repo, [item.model_dump() for item in request.items], request.operator
    )


class BirdReview(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    category: Category
    reward: Reward | None = None
    reason: str = Field(min_length=1, max_length=300)
    updated_at: int | None
    source_ts: int | None


@capabilities_router.post("/data/records/{platform}/{kind}/{result_id}/category")
async def review_category(platform: ResultPlatform, kind: ResultKind, result_id: int, request: BirdReview):
    return await checked(bird_governance.review(repo, platform, kind, result_id, request))


def bird_filters(bird_category: Optional[Category] = None, bird_reward: Optional[Reward] = None, bird_review: Optional[bool] = None,
                 priority_first: bool = False, source: Literal['glimmer', 'workbuddy', 'both'] | None = None):
    return dict(bird_category=bird_category, bird_reward=bird_reward, bird_review=bird_review,
                priority_first=priority_first, source=source)


async def query_results(platform, kind, tid, keyword, account_id, limit, offset, fmt=None, province=None, city=None,
                        lead_status=None, deduplicate=False, **filters):
    if platform not in task_results.RESULT_TABLES:
        raise HTTPException(422, "该平台结果请通过历史文件查看")
    if kind == "dynamics" and (platform != "bili" or tid or account_id):
        raise HTTPException(422, "动态查询适用于哔哩哔哩的历史数据")
    query, fields = task_results.statement(platform, kind, tid, keyword, account_id, province=province, city=city,
                                           lead_status=lead_status, deduplicate=deduplicate, **filters)
    if fmt:
        return StreamingResponse(
            task_results.export(repo, query, fields, fmt),
            media_type="text/csv" if fmt == "csv" else "application/json",
            headers={
                "Content-Disposition": f'attachment; filename="{platform}-{tid or "all"}-{kind}.{fmt}"'
            },
        )
    return await task_results.results(repo, query, limit, offset)


@router.get("/{task_id}/results")
async def results(
    task_id: str,
    filters: dict = Depends(bird_filters),
    kind: Kind = "content",
    deduplicate: bool = False,
    lead_status: Optional[LeadStatus] = None,
    keyword: Optional[str] = None,
    account_id: Optional[str] = None,
    province: Optional[str] = Query(None, max_length=64),
    city: Optional[str] = Query(None, max_length=64),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    task = await get_task(task_id)
    return await query_results(
        task["platform"], kind, task_id, keyword, account_id, limit, offset, province=province, city=city,
        lead_status=lead_status, deduplicate=deduplicate, **filters,
    )


@router.get("/{task_id}/export")
async def export(
    task_id: str,
    filters: dict = Depends(bird_filters),
    kind: Kind = "content",
    deduplicate: bool = False,
    lead_status: Optional[LeadStatus] = None,
    keyword: Optional[str] = None,
    account_id: Optional[str] = None,
    province: Optional[str] = Query(None, max_length=64),
    city: Optional[str] = Query(None, max_length=64),
    format: Literal["csv", "json"] = "csv",
):
    task = await get_task(task_id)
    return await query_results(
        task["platform"], kind, task_id, keyword, account_id, 0, 0, format, province, city, lead_status, deduplicate, **filters
    )


@capabilities_router.get("/data/records")
async def records(
    filters: dict = Depends(bird_filters),
    platform: ResultPlatform = "xhs",
    kind: ResultKind = "content",
    deduplicate: bool = False,
    lead_status: Optional[LeadStatus] = None,
    keyword: Optional[str] = None,
    account_id: Optional[str] = None,
    province: Optional[str] = Query(None, max_length=64),
    city: Optional[str] = Query(None, max_length=64),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    format: Optional[Literal["csv", "json"]] = None,
):
    return await query_results(platform, kind, None, keyword, account_id, limit, offset, format, province, city,
                               lead_status, deduplicate, **filters)


@capabilities_router.get("/data/regions")
async def region_options(
    filters: dict = Depends(bird_filters),
    platform: ResultPlatform = "xhs",
    kind: ResultKind = "content",
    lead_status: Optional[LeadStatus] = None,
    task_id: Optional[str] = None,
    keyword: Optional[str] = None,
    account_id: Optional[str] = None,
    province: Optional[str] = Query(None, max_length=64),
):
    if task_id:
        task = await get_task(task_id)
        platform = task["platform"]
    if kind == "dynamics" and (platform != "bili" or task_id or account_id):
        raise HTTPException(422, "动态查询适用于哔哩哔哩的历史数据")
    query, _ = task_results.statement(platform, kind, task_id, keyword, account_id, lead_status=lead_status, **filters)
    options = await task_results.regions(repo, query)
    if province:
        query, _ = task_results.statement(platform, kind, task_id, keyword, account_id, province=province, lead_status=lead_status, **filters)
        options["cities"] = (await task_results.regions(repo, query))["cities"]
    return options


@capabilities_router.get("/config/capabilities")
async def get_capabilities():
    return capabilities()


@capabilities_router.post("/data/records/delete-preview")
async def preview_record_delete(request: RecordSelectionRequest):
    from api.services.record_deletion import preview

    return await checked(preview(repo, request))


@capabilities_router.get("/data/records/{platform}/{record_id}/images")
async def record_images(platform: ResultPlatform, record_id: int, kind: Kind = "content"):
    from api.services.result_images import images

    return await checked(images(repo, platform, record_id, kind))


@capabilities_router.get('/data/records/{platform}/{record_id}/sources')
async def record_sources(platform: LeadPlatform, record_id: int):
    from database.workbuddy import details
    model, _, key = task_results.RESULT_TABLES[platform]
    async with repo.sessions() as db:
        row = await db.get(model, record_id)
        if not row or row.withdrawn:
            raise HTTPException(404, '原帖不可用')
        return await details(db, platform, getattr(row, key))


@capabilities_router.get('/data/records/{platform}/{record_id}/video')
async def record_video(platform: LeadPlatform, record_id: int, request: Request, download: bool = False):
    import asyncio
    from api.services.workbuddy_media import video_response
    from api.services.media_store import STORAGE_ERRORS
    async with repo.sessions() as db:
        row = await db.get(task_results.RESULT_TABLES[platform][0], record_id)
        if not row or row.withdrawn:
            raise HTTPException(404, '原帖不可用')
        key = row.video_object_key
    try:
        return await asyncio.to_thread(video_response, request, platform, key, download)
    except STORAGE_ERRORS:
        raise HTTPException(503, '视频存储暂时不可用') from None


@capabilities_router.get("/data/records/{platform}/{record_id}/images/{index}")
async def stored_image(platform: LeadPlatform, record_id: int, index: int):
    from api.services.result_images import stored_image
    data, mime = await checked(stored_image(repo, platform, record_id, index))
    return Response(data, media_type=mime, headers={"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff"})


@capabilities_router.delete("/data/records")
async def delete_records(request: RecordDeleteRequest):
    from api.services.record_deletion import remove

    return await checked(remove(repo, request))


@capabilities_router.get("/config/cities")
async def get_cities(q: str = Query("", max_length=80)):
    from config.cities import search_cities

    return search_cities(q)


@capabilities_router.get("/config/task-options")
async def options():
    return {
        "storage": "sqlite" if repo.sqlite else "db",
        "worker_slots": 1 if repo.sqlite else 2,
    }


async def serve_qr(**scope):
    path = await find_qr(repo, **scope)
    if not path:
        raise HTTPException(404, "二维码尚未生成或已失效")
    return FileResponse(path, media_type="image/png", headers={"Cache-Control": "no-store"})


@router.get("/{task_id}/qrcode")
async def task_qr(task_id: str, shard_id: Optional[str] = None):
    return await serve_qr(task_id=task_id, shard_id=shard_id)


@router.post("/{task_id}/shards/{shard_id}/reauth", response_model=TaskResponse)
async def task_reauth(task_id: str, shard_id: str):
    return await checked(repo.reauthenticate(task_id, shard_id))


@router.get("/{task_id}/qrcode/status")
async def qr_status(task_id: str, shard_id: Optional[str] = None):
    path = await find_qr(repo, task_id=task_id, shard_id=shard_id)
    try:
        return (
            {"ready": True, "updated_at": path.stat().st_mtime_ns // 1000000}
            if path
            else {"ready": False, "updated_at": None}
        )
    except FileNotFoundError:
        return {"ready": False, "updated_at": None}


@capabilities_router.get("/sources")
async def list_sources():
    return await source_control.list_sources(repo)


@capabilities_router.post("/sources", status_code=201)
async def create_source(request: SourceRequest):
    return await checked(source_control.save_source(repo, request))


@capabilities_router.put("/sources/{source_id}")
async def update_source(source_id: str, request: SourceRequest):
    return await checked(source_control.save_source(repo, request, source_id))


@accounts_router.get("", response_model=list[AccountResponse])
async def accounts(platform: Optional[str] = None, status: Literal["active", "deleted"] = "active"):
    return await account_lifecycle.inventory(repo, platform, status == "deleted")


@accounts_router.post("", response_model=AccountResponse, status_code=201)
async def create_account(request: AccountCreateRequest):
    if request.login_type.value == "cookie" and not request.cookies:
        raise HTTPException(422, "Cookie 登录需要填写 Cookie")
    if request.platform.value not in PLATFORMS or request.login_type.value == "phone":
        raise HTTPException(422, "请选择受支持的平台和扫码或 Cookie 登录")
    async with repo.write() as db:
        name = await checked(repo.account_alias(db, request.platform.value, request.name))
        try:
            row = repo.new_account(
                name, request.platform.value, request.login_type.value, request.cookies
            )
            row.login_required = row.login_type == "qrcode"
            source_control.configure_account(db, row, request, create=True)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        db.add(row)
        await db.flush()
        return account_lifecycle.account_view(row, await db.get(m.CrawlerSource, row.source_id))


@accounts_router.patch("/{account_id}", response_model=AccountResponse)
async def update_account(account_id: str, request: AccountUpdateRequest):
    async with repo.write() as db:
        row = await db.get(m.CrawlerAccount, account_id)
        if not row or row.deleted_at:
            raise HTTPException(404, "账号不存在")
        busy = await db.scalar(
            select(m.CrawlerTaskShard.shard_id)
            .where(
                m.CrawlerTaskShard.account_id == account_id,
                m.CrawlerTaskShard.lease_token.is_not(None),
            )
            .limit(1)
        )
        if row.cleanup_action or busy or account_id in await active_account_sessions(db):
            raise HTTPException(409, "该账号正在使用中，请在空闲后编辑")
        if request.login_type and request.login_type.value == "phone":
            raise HTTPException(422, "请选择扫码或 Cookie 登录")
        if request.name is not None:
            row.name = await checked(repo.account_alias(db, row.platform, request.name, exclude_id=account_id))
        if request.login_type:
            row.login_type = request.login_type.value
        if request.cookies is not None:
            try:
                row.encrypted_cookies = encrypt_secret(request.cookies)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from None
            row.login_status = "unknown"
            row.needs_attention = False
        if request.needs_attention is not None:
            row.needs_attention = request.needs_attention
        try:
            source_control.configure_account(db, row, request, create=row.platform == "tieba" and not row.source_id)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        if "remark" in request.model_fields_set:
            from database.account_names import refresh_name
            await refresh_name(db, row)
        await db.flush()
        return account_lifecycle.account_view(row, await db.get(m.CrawlerSource, row.source_id) if row.source_id else None)


@accounts_router.delete("/trash")
async def empty_trash():
    return await checked(account_lifecycle.purge(repo))


@accounts_router.post("/{account_id}/logout", status_code=202)
async def logout_account(account_id: str):
    return await checked(account_lifecycle.request_cleanup(repo, account_id, "logout"))


@accounts_router.delete("/{account_id}", status_code=202)
async def trash_account(account_id: str):
    return await checked(account_lifecycle.request_cleanup(repo, account_id, "delete"))


@accounts_router.post("/{account_id}/restore")
async def restore_account(account_id: str):
    return await checked(account_lifecycle.restore(repo, account_id))


@accounts_router.delete("/{account_id}/purge")
async def purge_account(account_id: str):
    return await checked(account_lifecycle.purge(repo, account_id))


@accounts_router.get("/{account_id}/qrcode")
async def account_qr(account_id: str):
    return await serve_qr(account_id=account_id)


@accounts_router.post('/{account_id}/metadata-reset', response_model=AccountResponse)
async def reset_metadata(account_id: str):
    return await checked(account_lifecycle.reset_metadata(repo, account_id))


@accounts_router.get("/{account_id}/risk-events")
async def account_risk_events(account_id: str):
    from api.services.account_risk import events
    return await checked(events(repo, account_id))


@accounts_router.post("/{account_id}/risk-review", response_model=AccountResponse)
async def account_risk_review(account_id: str, request: RiskReviewRequest):
    from api.services.account_risk import review
    return await checked(review(repo, account_id, request))


@accounts_router.post("/{account_id}/{purpose}", response_model=TaskResponse)
async def session_task(account_id: str, purpose: Literal["login", "health"]):
    async with repo.sessions() as db:
        acc = await db.get(m.CrawlerAccount, account_id)
        if not acc or acc.deleted_at:
            raise HTTPException(404, "账号不存在")
        if acc.cleanup_action:
            raise HTTPException(409, "账号正在清理，请稍后重试")
    cfg = TaskCreateRequest(
        name=acc.name[:250] + (" · 登录" if purpose == "login" else " · 验证"),
        platform=acc.platform,
        targets=["账号验证"],
        login_type=acc.login_type,
        account_ids=[account_id],
        headless=True,
        enable_comments=False,
    ).model_dump(mode="json")
    return await checked(repo.create(cfg, purpose=purpose, queue=True))


@proxy_router.get("")
async def list_pools():
    return await proxy_service.pools(repo)


@proxy_router.post("", status_code=201)
async def create_pool(request: ProxyPoolCreateRequest):
    return await checked(proxy_service.save_pool(repo, request))


@proxy_router.patch("/{pool_id}")
async def patch_pool(pool_id: str, request: ProxyPoolUpdateRequest):
    return await checked(proxy_service.save_pool(repo, request, pool_id))


@proxy_router.post("/{pool_id}/test")
async def test_pool(pool_id: str):
    return await checked(proxy_service.check_pool(repo, pool_id))


@proxy_router.get("/{pool_id}/endpoints")
async def endpoints(pool_id: str):
    async with repo.sessions() as db:
        if not await db.get(m.CrawlerProxyPool, pool_id):
            raise HTTPException(404, "代理池不存在")
        return [
            public(row, {"url_encrypted"})
            for row in await db.scalars(
                select(m.CrawlerProxyEndpoint).where(
                    m.CrawlerProxyEndpoint.pool_id == pool_id,
                    m.CrawlerProxyEndpoint.enabled.is_(True),
                )
            )
        ]
