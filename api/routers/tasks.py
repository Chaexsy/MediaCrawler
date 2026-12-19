"""Persistent task management, account sessions, proxy inventory and database results."""

from typing import Literal, Optional
from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import FileResponse, StreamingResponse, Response
from sqlalchemy import select, func

from api.schemas.tasks import (
    AccountCreateRequest,
    AccountUpdateRequest,
    AccountResponse,
    TaskCreateRequest,
    TaskUpdateRequest,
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
from api.services import collection_diagnostics, lead_review, proxy_service, source_control, task_results
from api.services.task_service import get_task_service, find_qr
from api.services.task_store import public
from api.services.secrets import encrypt_secret
from config.capabilities import capabilities, PLATFORMS
from database import task_models as m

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
    keyword: Optional[str] = Query(None, max_length=255),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
):
    items, total = await repo.list_tasks(
        status=status, platform=platform, keyword=keyword, limit=limit, offset=offset
    )
    return dict(items=items, total=total, limit=limit, offset=offset)


@router.post("", response_model=TaskResponse, status_code=201)
async def create_task(request: TaskCreateRequest):
    return await checked(service.create(request))


@router.get("/summary")
async def task_summary():
    await repo.ensure_schema()
    async with repo.sessions() as db:
        counts = dict(
            (
                await db.execute(
                    select(m.CrawlerTask.status, func.count()).where(m.CrawlerTask.status != "archived").group_by(m.CrawlerTask.status)
                )
            ).all()
        )
        blocked = await db.scalar(select(func.count()).select_from(m.CrawlerTask).where(
            m.CrawlerTask.status.in_(("paused", "pausing")),
            m.CrawlerTask.error_code.is_not(None) | (m.CrawlerTask.risk_event_ids_json != "[]")))
    return {
        "total": sum(counts.values()),
        "running": sum(counts.get(s, 0) for s in ("queued", "running", "pausing", "stopping")),
        "completed": counts.get("completed", 0),
        "attention": blocked + sum(counts.get(s, 0) for s in ("awaiting_login", "failed", "interrupted")),
    }


@router.patch("/{task_id}", response_model=TaskResponse)
async def update_task(task_id: str, request: TaskUpdateRequest):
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


@router.post("/{task_id}/switch-account", response_model=TaskResponse)
async def switch_task_account(task_id: str, request: SwitchAccountRequest):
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


async def query_results(platform, kind, tid, keyword, account_id, limit, offset, fmt=None, province=None, city=None,
                        lead_status=None, deduplicate=False):
    if platform not in task_results.RESULT_TABLES:
        raise HTTPException(422, "该平台结果请通过历史文件查看")
    if kind == "dynamics" and (platform != "bili" or tid or account_id):
        raise HTTPException(422, "动态查询适用于哔哩哔哩的历史数据")
    query, fields = task_results.statement(platform, kind, tid, keyword, account_id, province=province, city=city,
                                           lead_status=lead_status, deduplicate=deduplicate)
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
        lead_status=lead_status, deduplicate=deduplicate,
    )


@router.get("/{task_id}/export")
async def export(
    task_id: str,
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
        task["platform"], kind, task_id, keyword, account_id, 0, 0, format, province, city, lead_status, deduplicate
    )


@capabilities_router.get("/data/records")
async def records(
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
                               lead_status, deduplicate)


@capabilities_router.get("/data/regions")
async def region_options(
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
    query, _ = task_results.statement(platform, kind, task_id, keyword, account_id, lead_status=lead_status)
    options = await task_results.regions(repo, query)
    if province:
        query, _ = task_results.statement(platform, kind, task_id, keyword, account_id, province=province, lead_status=lead_status)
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
async def accounts(platform: Optional[str] = None):
    async with repo.sessions() as db:
        q = select(m.CrawlerAccount).order_by(m.CrawlerAccount.created_at.desc())
        if platform:
            q = q.where(m.CrawlerAccount.platform == platform)
        busy = set(await db.scalars(select(m.CrawlerTaskShard.account_id).where(m.CrawlerTaskShard.lease_token.is_not(None))))
        if busy:
            sources = select(m.CrawlerAccount.source_id).where(m.CrawlerAccount.account_id.in_(busy))
            busy.update(await db.scalars(select(m.CrawlerAccount.account_id).where(m.CrawlerAccount.source_id.in_(sources))))
        return [{**public(row, {"encrypted_cookies"}), "busy": row.account_id in busy} for row in await db.scalars(q)]


@accounts_router.post("", response_model=AccountResponse, status_code=201)
async def create_account(request: AccountCreateRequest):
    if request.login_type.value == "cookie" and not request.cookies:
        raise HTTPException(422, "Cookie 登录需要填写 Cookie")
    if request.platform.value not in PLATFORMS or request.login_type.value == "phone":
        raise HTTPException(422, "请选择受支持的平台和扫码或 Cookie 登录")
    async with repo.write() as db:
        try:
            row = repo.new_account(
                request.name, request.platform.value, request.login_type.value, request.cookies
            )
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        db.add(row)
        await db.flush()
        return public(row, {"encrypted_cookies"})


@accounts_router.patch("/{account_id}", response_model=AccountResponse)
async def update_account(account_id: str, request: AccountUpdateRequest):
    async with repo.write() as db:
        row = await db.get(m.CrawlerAccount, account_id)
        if not row:
            raise HTTPException(404, "账号不存在")
        busy = await db.scalar(
            select(m.CrawlerTaskShard.shard_id)
            .where(
                m.CrawlerTaskShard.account_id == account_id,
                m.CrawlerTaskShard.lease_token.is_not(None),
            )
            .limit(1)
        )
        if busy:
            raise HTTPException(409, "请先停止使用该账号的任务")
        if request.login_type and request.login_type.value == "phone":
            raise HTTPException(422, "请选择扫码或 Cookie 登录")
        if request.name:
            row.name = request.name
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
        return public(row, {"encrypted_cookies"})


@accounts_router.get("/{account_id}/qrcode")
async def account_qr(account_id: str):
    return await serve_qr(account_id=account_id)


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
        if not acc:
            raise HTTPException(404, "账号不存在")
    cfg = TaskCreateRequest(
        name=acc.name + (" · 登录" if purpose == "login" else " · 验证"),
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
