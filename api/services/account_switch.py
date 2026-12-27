"""Switch an inactive task in place without rebuilding shards or result ownership."""
import hashlib
import json

from sqlalchemy import delete, select

from api.schemas.tasks import AssignAccountRequest
from database import task_models as m
from tools.browser_environment import MANAGED_PLATFORMS
from .source_control import members, task_block
from .task_store import active_account_sessions, report, stored_counts, task_view, utcnow


def switch_hash(request):
    # Keep idempotent replies for switches recorded before force_qr was added.
    return hashlib.sha256(request.model_dump_json(exclude_defaults=True).encode()).hexdigest()


async def switch_context(repo, db, task_id, request):
    task = await db.get(m.CrawlerTask, task_id)
    if not task:
        raise KeyError(task_id)
    if task.purpose != "crawl":
        raise ValueError("仅采集任务可以切换账号")
    shards = await repo.shards(db, task_id)
    if task.status != "paused" or any(s.lease_token for s in shards):
        raise ValueError("请先暂停任务并等待全部 Worker 退出")
    if await db.scalar(select(m.CrawlerProxyLease.lease_id).where(
        m.CrawlerProxyLease.task_id == task_id, m.CrawlerProxyLease.released_at.is_(None)
    ).limit(1)):
        raise ValueError("代理租约尚未释放，请稍后重试")
    if (task.config_fingerprint != request.expected_fingerprint or
            task.checkpoint_version != request.expected_checkpoint_version):
        raise ValueError("任务配置或进度已变化，请刷新后重新选择账号")
    account = await db.get(m.CrawlerAccount, request.account_id)
    if not account or account.platform != task.platform or account.deleted_at or account.cleanup_action:
        raise ValueError("账号不存在或平台不匹配")
    if isinstance(request, AssignAccountRequest) and account.name != request.expected_account_name:
        raise ValueError("账号名称已变化，请重新选择账号")
    if json.loads(task.account_ids_json) == [account.account_id]:
        raise ValueError("请选择与当前任务不同的账号")
    if account.risk_state != "clear":
        raise ValueError("新账号存在未处理的风险事件，请在账号中心确认")
    if account.cooldown_until and account.cooldown_until > utcnow():
        raise ValueError("新账号仍在限频等待期")
    group = await members(db, account)
    if isinstance(request, AssignAccountRequest):
        # Saving a paused assignment makes no platform requests. Resume and claim enforce permissions.
        if await db.scalar(select(m.CrawlerAccount.account_id).where(
            m.CrawlerAccount.account_id.in_(group), m.CrawlerAccount.risk_state != "clear"
        ).limit(1)):
            raise ValueError("同一授权来源存在未处理的账号风险，请在账号中心逐项复核")
    elif reason := await task_block(db, task, account_ids=[account.account_id]):
        raise ValueError(reason)
    if group.intersection(await active_account_sessions(db)):
        raise ValueError("新账号正在进行登录或健康检查，请稍后重试")
    if await db.scalar(select(m.CrawlerTaskShard.shard_id).where(
        m.CrawlerTaskShard.account_id.in_(group),
        m.CrawlerTaskShard.lease_token.is_not(None)
    ).limit(1)):
        raise ValueError("新账号正在使用中，请等待其任务退出")
    return task, shards, account


async def switch_login(db, task_id, request):
    # The request UUID identifies only the login job. The paused task keeps its own ID.
    login = await db.get(m.CrawlerTask, str(request.request_id))
    if login and (login.purpose != "login" or login.config_fingerprint != switch_hash(request)
                  or json.loads(login.storage_json).get("switch_for") != task_id):
        raise ValueError("登录请求与本次切换不匹配，请重新验证")
    return login


async def start_switch_login(repo, task_id, request):
    """Run the target profile's login flow without claiming a collection shard."""
    async with repo.write() as db:
        existing = await switch_login(db, task_id, request)
        if existing:
            shards = await repo.shards(db, existing.task_id)
            return (await stored_counts(db, [task_view(existing, shards)]))[0]
        task, _, account = await switch_context(repo, db, task_id, request)
        from . import douyin_pc
        if douyin_pc.managed(task.platform) and (reason := await douyin_pc.blocked(db, task.proxy_pool_id)):
            raise ValueError(reason)
        if task.platform not in MANAGED_PLATFORMS:
            raise ValueError("该平台不支持切换前验证登录")
        if request.force_qr and (task.platform != "xhs" or account.login_type != "qrcode"):
            raise ValueError("主动重新扫码仅适用于小红书扫码账号")
        ids = json.dumps([account.account_id])
        settings = json.loads(task.storage_json)
        targets = ["账号验证"]
        login = m.CrawlerTask(
            task_id=str(request.request_id), name=account.name[:240] + " · 切换前登录",
            purpose="login", status="queued", platform=task.platform, crawler_type="search",
            login_type=account.login_type, account_ids_json=ids, targets_json=json.dumps(targets),
            proxy_pool_id=task.proxy_pool_id, authorization_until=task.authorization_until,
            save_option="sqlite" if repo.sqlite else "db", recovery_policy="manual",
            config_fingerprint=switch_hash(request), storage_json=json.dumps({
                "switch_for": task_id, "force_qr": request.force_qr, "start_page": 1,
                "request_interval": settings["request_interval"], "headless": False,
                "exclude_irrelevant": False, "enable_metadata": False,
                "enable_comments": False, "enable_sub_comments": False, "enable_media": False,
            }),
        )
        return await repo.save_task(db, login, targets)


async def switch_account(repo, task_id, request):
    request_hash = switch_hash(request)
    async with repo.write() as db:
        previous = await db.get(m.CrawlerAccountSwitch, (task_id, str(request.request_id)))
        if previous:
            if previous.request_hash != request_hash:
                raise ValueError("该请求编号已用于其他切换，请刷新后重试")
            return json.loads(previous.result_json)
        task, shards, account = await switch_context(repo, db, task_id, request)
        if task.platform in MANAGED_PLATFORMS and not isinstance(request, AssignAccountRequest):
            login = await switch_login(db, task_id, request)
            if (not login or login.status != "completed" or login.current_account_id != account.account_id
                    or login.login_type != account.login_type or account.login_status != "verified"
                    or account.needs_attention or not account.last_verified_at or not login.started_at
                    or not login.finished_at or not login.started_at <= account.last_verified_at <= login.finished_at):
                raise ValueError("请先完成本次切换的新账号登录验证")
        before = [{key: getattr(s, key) for key in (
            "shard_id", "target_index", "status", "current_page", "current_offset", "account_id"
        )} for s in shards]
        old_accounts = json.loads(task.account_ids_json)
        start_page = json.loads(task.storage_json)["start_page"]
        unfinished = [s for s in shards if s.status not in ("completed", "skipped")]
        await db.execute(delete(m.CrawlerCheckpoint).where(
            m.CrawlerCheckpoint.shard_id.in_([s.shard_id for s in unfinished]),
            m.CrawlerCheckpoint.boundary.not_in(("detail", "verification", "comments", "replies", "account_switch")),
        ))
        # The incident remains auditable, but its closed browser cannot be reused by a new account.
        markers = await db.scalars(select(m.CrawlerCheckpoint).where(
            m.CrawlerCheckpoint.shard_id.in_([s.shard_id for s in unfinished]),
            m.CrawlerCheckpoint.boundary.in_(("verification", "comments", "replies")),
        ))
        for marker in markers:
            state = json.loads(marker.payload_json)
            if marker.boundary != "verification":
                if state.get("done"):
                    marker.payload_json = json.dumps({"done": True})
                else:
                    await db.delete(marker)
                continue
            state.update(phase="closed", requested=False, message="账号已切换，原验证会话已关闭")
            marker.payload_json = json.dumps(state, ensure_ascii=False)
        for shard in unfinished:
            shard.account_id, shard.status = account.account_id, "paused"
            shard.current_page, shard.current_offset = start_page, 0
            shard.current_cursor = shard.current_since_id = shard.current_search_id = None
            shard.last_error = shard.next_run_at = None
        # Every future round must also discard target metadata tied to the old account.
        from database.task_mapping import scope_key
        await db.execute(delete(m.CrawlerCheckpoint).where(
            m.CrawlerCheckpoint.task_id == task_id, m.CrawlerCheckpoint.boundary == "account_switch",
        ))
        for shard in shards:
            db.add(m.CrawlerCheckpoint(task_id=task_id, shard_id=shard.shard_id,
                boundary="account_switch", scope=scope_key("account_switch", ""),
                payload_json=json.dumps({"account_id": account.account_id, "refresh_target_session": True})))
        task.account_ids_json = json.dumps([account.account_id])
        task.login_type = account.login_type
        task.control_requested, task.status = "pause", "paused"
        task.current_account_id = account.account_id
        task.current_page, task.current_offset = start_page, 0
        task.current_cursor = task.current_since_id = task.current_search_id = None
        task.current_worker_id = task.current_proxy_lease_id = task.heartbeat_at = None
        task.next_run_at = task.schedule_planned_at = None
        if task.error_code == "account_missing":
            task.error_code = task.last_error = None
        task.checkpoint_version += 1
        task.config_fingerprint = hashlib.sha256((task.config_fingerprint + request_hash).encode()).hexdigest()
        report(db, task, f"已切换账号，{len(unfinished)} 个未完成分片将从第 {start_page} 页重扫，任务保持暂停", "account_switch",
               details={"request_id": str(request.request_id), "previous_accounts": old_accounts,
                        "account_id": account.account_id, "shards_before": before})
        result = (await stored_counts(db, [task_view(task, shards)]))[0]
        db.add(m.CrawlerAccountSwitch(task_id=task_id, request_id=str(request.request_id),
                                     request_hash=request_hash, result_json=json.dumps(result)))
        return result
