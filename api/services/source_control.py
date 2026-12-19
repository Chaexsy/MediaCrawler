"""Source permissions, shared account limits and request accounting under the queue lock."""
import json
from collections import defaultdict
from datetime import timedelta, timezone

from sqlalchemy import select

from database import task_models as m
from tools.browser_environment import MANAGED_PLATFORMS
from .task_store import public, report, uid, utcnow

METADATA_MISS_LIMIT = 20
SOURCE_BUDGET_REASON = "来源今日共享请求预算已用完，北京时间次日零点恢复额度"
OPERATION_LABELS = {
    "login": "登录检查", "search": "搜索", "creator": "作者列表", "detail": "详情",
    "comments": "评论", "sub_comments": "回复", "metadata": "地点补查", "media": "媒体",
    "schedule": "定时执行",
}


def billing_day(now):
    return (now + timedelta(hours=8)).date().isoformat()


def used_today(source, now):
    return source.used if source.budget_day == billing_day(now) else 0


def required_operations(platform, purpose, mode, settings, scheduled):
    operations = {"login"}
    if purpose == "crawl":
        operations.add(mode)
        if platform == "xhs" or mode == "creator" or settings.get("refresh_budget"):
            operations.add("detail")
        if scheduled:
            operations.add("schedule")
        for option in ("comments", "sub_comments", "media"):
            if settings.get("enable_" + option):
                operations.add(option)
    return operations


def source_block(source, platform, operations, now, *, check_budget=True):
    if not source or source.platform != platform:
        return "账号尚未绑定有效来源，请在账号中心登记授权"
    if not source.enabled:
        return "来源授权已停用"
    if source.expires_at <= now:
        return "来源授权已到期"
    missing = operations.difference(json.loads(source.operations_json))
    if missing:
        return "来源缺少操作授权 · " + "、".join(OPERATION_LABELS.get(op, op) for op in sorted(missing))
    if check_budget and used_today(source, now) >= source.daily_budget:
        return SOURCE_BUDGET_REASON
    return None


async def members(db, account):
    if not account.source_id:
        return {account.account_id}
    return set(await db.scalars(select(m.CrawlerAccount.account_id).where(
        m.CrawlerAccount.source_id == account.source_id)))


async def task_block(db, task, *, account_ids=None, check_budget=True, check_risk=True):
    if task.platform not in MANAGED_PLATFORMS:
        return None
    ids = account_ids if account_ids is not None else json.loads(task.account_ids_json)
    operations = required_operations(task.platform, task.purpose, task.crawler_type,
                                     json.loads(task.storage_json), task.schedule_interval_minutes)
    now = utcnow()
    sources = set()
    for aid in ids:
        account = await db.get(m.CrawlerAccount, aid)
        if not account or account.platform != task.platform:
            return "任务账号不存在或平台不匹配"
        source = await db.get(m.CrawlerSource, account.source_id) if account.source_id else None
        if reason := source_block(source, task.platform, operations, now, check_budget=check_budget):
            return f"{account.name} · {reason}"
        sources.add(source.source_id)
    if not sources:
        return "任务没有已授权的账号"
    if check_risk and await db.scalar(select(m.CrawlerAccount.account_id).where(
        m.CrawlerAccount.source_id.in_(sources), m.CrawlerAccount.risk_state != "clear").limit(1)):
        return "同一授权来源存在未处理的账号风险，请在账号中心逐项复核"
    return None


async def annotate_tasks(db, items):
    """Resolve permissions for a whole UI page without querying per shard."""
    ids = {aid for item in items if item["platform"] in MANAGED_PLATFORMS for aid in item["account_ids"]}
    if not ids:
        return
    accounts = dict((await db.execute(select(m.CrawlerAccount.account_id, m.CrawlerAccount.source_id)
                                     .where(m.CrawlerAccount.account_id.in_(ids)))).all())
    sources = {s.source_id: s for s in await db.scalars(select(m.CrawlerSource).where(
        m.CrawlerSource.source_id.in_(set(accounts.values()))))}
    restricted = set(await db.scalars(select(m.CrawlerAccount.source_id).where(
        m.CrawlerAccount.source_id.in_(sources), m.CrawlerAccount.risk_state != "clear")))
    now = utcnow()
    for item in items:
        if item["platform"] not in MANAGED_PLATFORMS:
            continue
        required = required_operations(item["platform"], item["purpose"], item["crawler_type"],
                                       item["storage"], item["schedule_interval_minutes"])
        for aid in item["account_ids"]:
            sid = accounts.get(aid)
            reason = source_block(sources.get(sid), item["platform"], required, now)
            if reason or sid in restricted:
                item["source_block"] = reason or "同一授权来源有待复核事件"
                break


async def pause_task(repo, db, task, reason, *, code="authorization"):
    task.control_requested, task.next_run_at = "pause", None
    task.last_error = reason
    task.error_code = "source_budget" if reason.endswith(SOURCE_BUDGET_REASON) else code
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
            select(m.CrawlerSource).order_by(m.CrawlerSource.platform, m.CrawlerSource.subject))]


async def save_source(repo, request, source_id=None):
    async with repo.write() as db:
        if source_id:
            source = await db.get(m.CrawlerSource, source_id)
            if not source:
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
        if any(a.source_id and a.source_id != source.source_id for a in accounts):
            raise ValueError("账号已绑定其他授权来源，请先核对原有绑定")
        if previous != selected:
            if any(a.risk_state != "clear" for a in accounts):
                raise ValueError("存在待复核事件，暂时不能变更账号分组")
            if await db.scalar(select(m.CrawlerTaskShard.shard_id).where(
                    m.CrawlerTaskShard.account_id.in_(previous | selected),
                    m.CrawlerTaskShard.lease_token.is_not(None)).limit(1)):
                raise ValueError("请先暂停相关任务，等待分片退出后调整分组")
            for account in accounts:
                account.source_id = source.source_id if account.account_id in selected else None
        await db.flush()
        tasks = await db.scalars(select(m.CrawlerTask).where(m.CrawlerTask.platform == source.platform))
        for task in tasks:
            if not (previous | selected).intersection(json.loads(task.account_ids_json)):
                continue
            report(db, task, "来源授权记录已更新", "source_change", details={
                "source_id": source.source_id, "version": source.version, "enabled": source.enabled,
                "reset_metadata": request.reset_metadata})
            if task.status in ("queued", "running", "awaiting_login") or (task.status == "completed" and task.next_run_at):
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
