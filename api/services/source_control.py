"""Source permissions, shared account limits and request accounting under the queue lock."""
import json
from collections import defaultdict
from datetime import timedelta, timezone

from sqlalchemy import select

from config.capabilities import account_operations, operation_dependencies
from database import task_models as m
from tools.browser_environment import MANAGED_PLATFORMS
from .task_store import public, report, uid, utcnow

METADATA_MISS_LIMIT = 20
SOURCE_BUDGET_REASON = "来源今日共享请求预算已用完，北京时间次日零点恢复额度"
ACCOUNT_BUDGET_REASON = "账号今日请求额度已用完，北京时间次日零点恢复额度"
OPERATION_LABELS = {
    "login": "登录检查", "search": "搜索", "creator": "作者列表", "detail": "详情",
    "comments": "评论", "sub_comments": "回复", "metadata": "地点补查", "media": "媒体",
    "schedule": "定时执行",
}


def billing_day(now):
    return (now + timedelta(hours=8)).date().isoformat()


def used_today(source, now):
    return source.used if source.budget_day == billing_day(now) else 0


def exhausted(policy, now):
    return policy.daily_budget is not None and used_today(policy, now) >= policy.daily_budget


def configure_account(db, account, settings, *, create=False):
    supported = account_operations(account.platform)
    if create:
        # A personal scope provides a stable accounting/cache key even without a shared group.
        account.source_id = uid()
        db.add(m.CrawlerSource(source_id=account.source_id, platform=account.platform, is_personal=True,
            subject=account.source_id, application="Glimmer", purpose="账号操作设置", evidence="",
            retention="", display_scope="", enabled=True, operations_json=json.dumps(["login", *supported])))
    if settings.operations is not None or create:
        selected = set(supported if settings.operations is None else settings.operations)
        if selected.difference(supported):
            raise ValueError("所选操作与账号平台不匹配")
        for key, dependencies in operation_dependencies(account.platform).items():
            if key in selected:
                selected.update(dependencies)
        account.operations_json = json.dumps(sorted(selected))
    if "remark" in settings.model_fields_set:
        account.remark = (settings.remark or "").strip() or None
    if "daily_budget" in settings.model_fields_set:
        account.daily_budget = settings.daily_budget
    if "expires_at" in settings.model_fields_set:
        value = settings.expires_at
        account.expires_at = value.astimezone(timezone.utc).replace(tzinfo=None) if value else None


def available_operations(account, source):
    supported = account_operations(account.platform)
    if not source:
        return [] if account.platform in MANAGED_PLATFORMS else list(supported)
    allowed = set(json.loads(source.operations_json))
    return [op for op in supported if op in allowed]


def permits(account, operation):
    return operation == "login" or account.operations_json is None or operation in json.loads(account.operations_json)


def account_block(account, source, platform, operations, now, *, purpose="crawl", check_budget=True):
    if not account or account.platform != platform or account.deleted_at:
        return "请重新选择同平台的有效账号"
    if account.cleanup_action:
        return account.cleanup_error or "账号正在清理登录数据"
    if purpose == "crawl" and account.login_required:
        return "请先在账号中心扫码登录"
    if account.expires_at and account.expires_at <= now:
        return "账号有效期已到，请在账号设置中核对"
    missing = {op for op in operations if not permits(account, op)}
    if missing:
        return "账号未开启操作 · " + "、".join(OPERATION_LABELS.get(op, op) for op in sorted(missing))
    if check_budget and exhausted(account, now):
        return ACCOUNT_BUDGET_REASON
    if source or platform in MANAGED_PLATFORMS:
        return source_block(source, platform, operations, now, check_budget=check_budget)
    return None


def required_operations(platform, purpose, mode, settings, scheduled):
    operations = {"login"}
    if purpose == "crawl":
        operations.add(mode)
        if platform in ("xhs", "tieba") or mode == "creator" or settings.get("refresh_budget"):
            operations.add("detail")
        if scheduled:
            operations.add("schedule")
        for option in ("comments", "sub_comments", "media"):
            if settings.get("enable_" + option):
                operations.add(option)
    return operations


def source_block(source, platform, operations, now, *, check_budget=True):
    if not source or source.platform != platform:
        return "账号尚未绑定有效权限，请在账号中心核对操作设置"
    if not source.enabled:
        return "来源授权已停用"
    if source.expires_at and source.expires_at <= now:
        return "来源授权已到期"
    missing = operations.difference(json.loads(source.operations_json))
    if missing:
        return "来源缺少操作授权 · " + "、".join(OPERATION_LABELS.get(op, op) for op in sorted(missing))
    if check_budget and exhausted(source, now):
        return SOURCE_BUDGET_REASON
    return None


async def members(db, account):
    if not account.source_id:
        return {account.account_id}
    return set(await db.scalars(select(m.CrawlerAccount.account_id).where(
        m.CrawlerAccount.source_id == account.source_id)))


async def task_block(db, task, *, account_ids=None, check_budget=True, check_risk=True):
    ids = account_ids if account_ids is not None else json.loads(task.account_ids_json)
    if not ids:
        return "待选账号，请在任务管理中选择账号"
    operations = required_operations(task.platform, task.purpose, task.crawler_type,
                                     json.loads(task.storage_json), task.schedule_interval_minutes or task.schedule_times_json)
    now = utcnow()
    sources = set()
    for aid in ids:
        account = await db.get(m.CrawlerAccount, aid)
        if not account or account.platform != task.platform:
            return "任务账号不存在或平台不匹配"
        source = await db.get(m.CrawlerSource, account.source_id) if account.source_id else None
        if reason := account_block(account, source, task.platform, operations, now,
                                   purpose=task.purpose, check_budget=check_budget):
            return f"{account.name} · {reason}"
        if source:
            sources.add(source.source_id)
    if check_risk and await db.scalar(select(m.CrawlerAccount.account_id).where(
        m.CrawlerAccount.source_id.in_(sources), m.CrawlerAccount.risk_state != "clear").limit(1)):
        return "同一授权来源存在未处理的账号风险，请在账号中心逐项复核"
    return None


async def annotate_tasks(db, items):
    """Resolve permissions for a whole UI page without querying per shard."""
    ids = {aid for item in items for aid in item["account_ids"]}
    accounts = {a.account_id: a for a in await db.scalars(select(m.CrawlerAccount).where(m.CrawlerAccount.account_id.in_(ids)))}
    sources = {s.source_id: s for s in await db.scalars(select(m.CrawlerSource).where(
        m.CrawlerSource.source_id.in_({a.source_id for a in accounts.values() if a.source_id})))}
    restricted = set(await db.scalars(select(m.CrawlerAccount.source_id).where(
        m.CrawlerAccount.source_id.in_(sources), m.CrawlerAccount.risk_state != "clear")))
    now = utcnow()
    for item in items:
        if not item["account_ids"]:
            item["source_block"] = "待选账号，请在任务管理中选择账号"
            continue
        if item.get('effective_request_interval') and any(
                accounts[aid].slow_until and accounts[aid].slow_until > now
                for aid in item['account_ids'] if aid in accounts):
            item['effective_request_interval'] = max(10, item['effective_request_interval'])
        required = required_operations(item["platform"], item["purpose"], item["crawler_type"],
                                       item["storage"], item["schedule_interval_minutes"] or item.get('schedule_times'))
        for aid in item["account_ids"]:
            account = accounts.get(aid)
            sid = account.source_id if account else None
            reason = account_block(account, sources.get(sid), item["platform"], required, now, purpose=item["purpose"])
            if reason or sid in restricted:
                item["source_block"] = reason or "同一授权来源有待复核事件"
                break


async def pause_task(repo, db, task, reason, *, code="authorization"):
    from .collection_diagnostics import record_incident
    from .task_store import uid
    if not task.control_requested:
        await record_incident(db, task, 'error', uid(), reason)
    task.control_requested, task.next_run_at = "pause", None
    task.last_error = reason
    task.error_code = "source_budget" if reason.endswith((SOURCE_BUDGET_REASON, ACCOUNT_BUDGET_REASON)) else code
    for shard in await repo.shards(db, task.task_id):
        if not shard.lease_token and shard.status not in ("completed", "skipped"):
            shard.status = "paused"
    await repo.aggregate(db, task)
    report(db, task, reason, task.error_code, "warning")


def source_view(source, ids):
    now = utcnow()
    return {**public(source, {"operations_json", "used", "budget_day"}),
            "operations": json.loads(source.operations_json), "account_ids": sorted(ids),
            "day": billing_day(now), "used": used_today(source, now),
            "metadata_paused": source.metadata_misses >= METADATA_MISS_LIMIT,
            "blocked_reason": source_block(source, source.platform, set(), now)}


async def list_sources(repo):
    await repo.ensure_schema()
    async with repo.sessions() as db:
        groups = defaultdict(list)
        for sid, aid in await db.execute(select(m.CrawlerAccount.source_id, m.CrawlerAccount.account_id)
                                         .where(m.CrawlerAccount.source_id.is_not(None))):
            groups[sid].append(aid)
        return [source_view(s, groups[s.source_id]) for s in await db.scalars(
            select(m.CrawlerSource).where(m.CrawlerSource.is_personal.is_(False)).order_by(
                m.CrawlerSource.platform, m.CrawlerSource.subject))]


async def save_source(repo, request, source_id=None):
    async with repo.write() as db:
        if source_id:
            source = await db.get(m.CrawlerSource, source_id)
            if not source or source.is_personal:
                raise KeyError(source_id)
            if request.version != source.version:
                raise ValueError("授权记录已变化，请刷新后重试")
            if (request.platform, request.subject) != (source.platform, source.subject):
                raise ValueError("来源平台和授权主体不能变更")
            source.version += 1
        else:
            if await db.scalar(select(m.CrawlerSource.source_id).where(
                    m.CrawlerSource.platform == request.platform, m.CrawlerSource.subject == request.subject)):
                raise ValueError("该平台授权主体已登记，请在已有来源中绑定账号")
            source = m.CrawlerSource(source_id=uid(), platform=request.platform, subject=request.subject)
        for name in ("application", "evidence", "purpose", "retention", "display_scope", "enabled", "daily_budget"):
            setattr(source, name, getattr(request, name))
        source.expires_at = request.expires_at.astimezone(timezone.utc).replace(tzinfo=None)
        source.operations_json = json.dumps(sorted(set(request.operations)))
        if request.reset_metadata:
            source.metadata_misses = 0
        db.add(source)
        selected = {str(aid) for aid in request.account_ids}
        accounts = list(await db.scalars(select(m.CrawlerAccount).where(
            (m.CrawlerAccount.source_id == source.source_id) | m.CrawlerAccount.account_id.in_(selected))))
        previous = {a.account_id for a in accounts if a.source_id == source.source_id}
        if selected - {a.account_id for a in accounts} or any(a.platform != source.platform for a in accounts):
            raise ValueError("账号不存在或与授权平台不匹配")
        if any(a.cleanup_action or a.deleted_at for a in accounts if a.account_id in selected):
            raise ValueError("请先完成账号清理或恢复账号")
        personal = []
        for account in accounts:
            if account.source_id and account.source_id != source.source_id:
                prior = await db.get(m.CrawlerSource, account.source_id)
                if not prior or not prior.is_personal:
                    raise ValueError("账号已绑定其他授权来源，请先核对原有绑定")
                personal.append(prior)
        if previous != selected:
            if any(a.risk_state != "clear" for a in accounts):
                raise ValueError("存在待复核事件，暂时不能变更账号分组")
            if await db.scalar(select(m.CrawlerTaskShard.shard_id).where(
                    m.CrawlerTaskShard.account_id.in_(previous | selected),
                    m.CrawlerTaskShard.lease_token.is_not(None)).limit(1)):
                raise ValueError("请先暂停相关任务，等待分片退出后调整分组")
            for account in accounts:
                account.source_id = source.source_id if account.account_id in selected else None
            for prior in personal:
                await db.delete(prior)
        await db.flush()
        tasks = await db.scalars(select(m.CrawlerTask).where(m.CrawlerTask.platform == source.platform))
        for task in tasks:
            if not (previous | selected).intersection(json.loads(task.account_ids_json)):
                continue
            report(db, task, "来源授权记录已更新", "source_change", details={
                "source_id": source.source_id, "version": source.version, "enabled": source.enabled,
                "reset_metadata": request.reset_metadata})
            if task.status in ("queued", "running", "awaiting_login") or task.next_run_at:
                if reason := await task_block(db, task, check_risk=False):
                    await pause_task(repo, db, task, reason)
        return source_view(source, selected)


async def increment(db, key, **counters):
    row = await db.get(m.CrawlerRequestUsage, key)
    if not row:
        db.add(m.CrawlerRequestUsage(**key, **counters))
        return
    for counter, count in counters.items():
        setattr(row, counter, getattr(row, counter) + count)


def usage_key(task, shard, source, purpose, now):
    return dict(day=billing_day(now), source_id=source.source_id, task_id=task.task_id,
                run_number=task.run_number, shard_id=shard.shard_id,
                account_id=shard.account_id, purpose=purpose)
