"""Read-only workbench diagnostics. No platform probes or external notifications."""
from datetime import timedelta

from sqlalchemy import case, func, select

from database import task_models as m
from .source_control import METADATA_MISS_LIMIT, billing_day, source_block
from .task_store import iso, utcnow

COUNTERS = ("attempts", "responses", "reviews", "would_skip", "skipped", "matched", "new_place", "ip_only", "no_gain")


def totals():
    return [func.sum(getattr(m.CrawlerRequestUsage, name)).label(name) for name in COUNTERS]


def run_summary(row, attempts):
    complete = row.statistics_complete
    added = row.new_content_count
    return dict(run_number=row.run_number, started_at=iso(row.started_at), finished_at=iso(row.finished_at),
                statistics_complete=complete, requests_used=int(attempts) if complete or attempts else None,
                new_content_count=added, requests_per_content=round(int(attempts) / added, 2) if complete and added else None)


async def usage_history(repo, task_id, limit=20, offset=0):
    await repo.ensure_schema()
    runs, usage = m.CrawlerTaskRun, m.CrawlerRequestUsage
    async with repo.sessions() as db:
        if not await db.get(m.CrawlerTask, task_id):
            raise KeyError(task_id)
        total = await db.scalar(select(func.count()).select_from(runs).where(runs.task_id == task_id))
        attempts = select(func.coalesce(func.sum(usage.attempts), 0)).where(
            usage.task_id == runs.task_id, usage.run_number == runs.run_number).scalar_subquery()
        rows = await db.execute(select(runs, attempts).where(runs.task_id == task_id)
                                .order_by(runs.run_number.desc()).limit(limit).offset(offset))
        return dict(items=[run_summary(row, count) for row, count in rows], total=total, limit=limit, offset=offset)


async def task_usage(repo, task_id, run_number):
    await repo.ensure_schema()
    usage = m.CrawlerRequestUsage
    async with repo.sessions() as db:
        task = await db.get(m.CrawlerTask, task_id)
        if not task:
            raise KeyError(task_id)
        run = task.run_number if run_number is None else run_number
        row = await db.get(m.CrawlerTaskRun, (task_id, run))
        if not row or (run_number is None and not task.started_at):
            return dict(run_number=run, started_at=None, finished_at=None, statistics_complete=None,
                        requests_used=None, new_content_count=None, requests_per_content=None, items=[])
        fields = (usage.source_id, usage.purpose)
        rows = await db.execute(select(*fields, *totals()).where(
            usage.task_id == task_id, usage.run_number == run).group_by(*fields).order_by(*fields))
        items = [dict(item) for item in rows.mappings()]
        return dict(**run_summary(row, sum(item["attempts"] for item in items)), items=items)


async def overview(repo):
    now = utcnow()
    day = billing_day(now)
    platforms = {p: {"platform": p, "last_page_at": None, "risk_count": 0, "active_accounts": 0,
                     **dict.fromkeys(COUNTERS, 0)} for p in ("xhs", "dy", "wb", "tieba")}
    alerts = []
    roles = await repo.runtime_health()
    if not roles.get("scheduler"):
        alerts.append({"code": "scheduler", "message": "调度器离线，定时任务暂时无法入队"})
    if not roles.get("browser_ready"):
        alerts.append({"code": "worker", "message": "暂无可接单且浏览器环境就绪的 Worker"})
    async with repo.sessions() as db:
        task, account, usage = m.CrawlerTask, m.CrawlerAccount, m.CrawlerRequestUsage
        for platform, last in await db.execute(select(task.platform, func.max(task.last_page_at)).where(
                task.platform.in_(platforms)).group_by(task.platform)):
            platforms[platform]["last_page_at"] = iso(last)
        platform = func.coalesce(m.CrawlerSource.platform, task.platform)
        rows = await db.execute(select(platform.label("platform"), *totals(),
            func.count(func.distinct(case((usage.attempts > 0, usage.account_id)))).label("active_accounts"))
            .select_from(usage).outerjoin(m.CrawlerSource, usage.source_id == m.CrawlerSource.source_id)
            .outerjoin(task, task.task_id == usage.task_id).where(usage.day == day, platform.in_(platforms))
            .group_by(platform))
        for row in rows.mappings():
            platforms[row["platform"]].update(row)
        for source in await db.scalars(select(m.CrawlerSource)):
            reason = source_block(source, source.platform, set(), now)
            if reason:
                alerts.append(dict(code="source_block", platform=source.platform, source_id=source.source_id,
                                   message=f"{source.subject} · {reason}"))
            if source.metadata_misses >= METADATA_MISS_LIMIT:
                alerts.append(dict(code="metadata_paused", platform=source.platform, source_id=source.source_id,
                                   message=f"{source.subject} · 地点补查连续 20 次未新增地点，等待复核"))
        for wait in await db.scalars(select(m.CrawlerServiceWait).where(m.CrawlerServiceWait.retry_at > now)):
            alerts.append(dict(code="service_wait", platform=wait.platform, until=iso(wait.retry_at),
                               message="平台服务处于等待期"))
        risks = await db.execute(select(account.platform, account.name, account.deleted_at, m.CrawlerRiskEvent).join(
            m.CrawlerRiskEvent, m.CrawlerRiskEvent.account_id == account.account_id).where(
            account.platform.in_(platforms), m.CrawlerRiskEvent.resolved_at.is_(None)))
        for platform, name, deleted_at, event in risks:
            platforms[platform]["risk_count"] += 1
            alerts.append(dict(code=event.state, platform=platform, event_id=event.event_id,
                               account_id=event.account_id, deleted=bool(deleted_at),
                               since=iso(event.created_at), until=iso(event.restriction_until),
                               message=f"{name} · {event.reason}"))
        candidates = await db.execute(select(task.task_id, task.name, task.platform, task.status, task.last_error,
                task.error_code, task.next_run_at, task.schedule_interval_minutes, task.risk_event_ids_json).where(
            task.purpose == "crawl", task.platform.in_(platforms), task.status.in_(("paused", "failed", "interrupted", "awaiting_login"))
            | (task.next_run_at <= now)))
        for row in candidates:
            details = dict(platform=row.platform, task_id=row.task_id)
            if (row.next_run_at and row.schedule_interval_minutes and row.status in ("completed", "running", "queued")
                    and now >= row.next_run_at + timedelta(minutes=row.schedule_interval_minutes)):
                alerts.append(dict(**details, code="overdue", since=iso(row.next_run_at), message=f"{row.name} · 调度逾期一个周期"))
            if row.risk_event_ids_json != "[]":
                continue
            if row.status in ("failed", "interrupted", "awaiting_login") or (row.status == "paused" and row.error_code):
                reason = row.last_error or ("等待登录" if row.status == "awaiting_login" else "采集中断")
                alerts.append(dict(**details, code=row.error_code or row.status, message=f"{row.name} · {reason}"))
    return dict(day=day, platforms=list(platforms.values()), alerts=alerts)
