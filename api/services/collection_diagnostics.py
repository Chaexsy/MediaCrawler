"""Read-only workbench diagnostics. No platform probes or external notifications."""
import json
from datetime import timedelta

from sqlalchemy import case, func, select

from database import task_models as m
from .source_control import METADATA_MISS_LIMIT, billing_day, source_block
from .task_store import iso, utcnow

COUNTERS = ("attempts", "responses", "reviews", "would_skip", "skipped", "matched", "new_place", "ip_only", "no_gain",
            "unmatched", "parse_errors", "network_errors")


def totals():
    return [func.sum(getattr(m.CrawlerRequestUsage, name)).label(name) for name in COUNTERS]


async def record_incident(db, task, kind, event_id, reason):
    if task.purpose != 'crawl' or not task.started_at:
        return
    run = await db.get(m.CrawlerTaskRun, (task.task_id, task.run_number))
    if not run or run.summary_json:
        return
    incidents = json.loads(run.incidents_json or '{"partial": true}')
    events = incidents.setdefault(kind, {})
    if event_id not in events:
        events[event_id] = dict(reason=reason[:500], at=iso(utcnow()))
        run.incidents_json = json.dumps(incidents, ensure_ascii=False)


async def run_totals(db, task_id, numbers):
    usage = m.CrawlerRequestUsage
    search = usage.purpose == 'search'
    rows = await db.execute(select(usage.run_number, func.sum(usage.attempts),
        func.sum(case((search, usage.attempts), else_=0)),
        func.count(func.distinct(case((search & (usage.attempts > 0), usage.shard_id)))))
        .where(usage.task_id == task_id, usage.run_number.in_(numbers)).group_by(usage.run_number))
    return {number: (int(count), int(queries), int(keywords)) for number, count, queries, keywords in rows}


def intake_summary(row):
    values = json.loads(row.intake_json or '{"partial":true}')
    partial = values.get('partial', False)
    counters = {name: values.get(name, None if partial else 0) for name in
                ('filtered', 'skipped_details', 'ai_calls', 'pending_review', 'prompt_tokens', 'completion_tokens')}
    price = None
    if not partial and not values.get('unpriced_calls'):
        price = values.get('cost_micro_cny', 0) / 1_000_000
    return dict(**counters, partial=partial, ai_cost_cny=price)


def run_summary(row, counts):
    if row.summary_json:
        return {**json.loads(row.summary_json), 'intake': intake_summary(row)}
    attempts, queries, keywords = counts
    complete = row.statistics_complete
    added = row.new_content_count
    incidents = json.loads(row.incidents_json or '{"partial": true}')
    partial = incidents.get('partial')
    duration = int((row.finished_at - row.started_at).total_seconds()) if row.started_at and row.finished_at else None
    return dict(run_number=row.run_number, started_at=iso(row.started_at), finished_at=iso(row.finished_at), intake=intake_summary(row),
                elapsed_seconds=duration, statistics_complete=complete, requests_used=attempts if complete or attempts else None,
                search_count=queries if complete else None, keyword_count=keywords if complete else None,
                verification_count=None if partial else len(incidents.get('verification', {})),
                exception_count=None if partial else len(incidents.get('error', {})),
                new_comment_count=row.new_comment_count, duplicate_count=row.duplicate_count,
                new_content_count=added, requests_per_content=round(attempts / added, 2) if complete and added else None)


async def complete_run(db, task, run):
    from .task_store import report
    if run.summary_json or task.purpose != 'crawl':
        return
    totals = await run_totals(db, task.task_id, [run.run_number])
    data = run_summary(run, totals.get(run.run_number, (0, 0, 0)))
    data['next_run_at'] = iso(task.next_run_at)
    run.summary_json = json.dumps(data, ensure_ascii=False)

    def local(value):
        return (value + timedelta(hours=8)).strftime('%Y-%m-%d %H:%M:%S') if value else '—'

    fields = [('执行关键词', 'keyword_count'), ('搜索查询', 'search_count'), ('总请求', 'requests_used'),
              ('安全验证', 'verification_count'), ('采集异常', 'exception_count'), ('新增内容', 'new_content_count'),
              ('新增评论', 'new_comment_count'), ('重复内容', 'duplicate_count'), ('平均请求/条', 'requests_per_content')]
    metrics = ' · '.join(f"{name} {data[key] if data[key] is not None else '—'}" for name, key in fields)
    message = (f'第 {run.run_number} 轮采集完成 · {task.name} · 北京时间 {local(run.started_at)} 至 {local(run.finished_at)}'
               f" · 耗时 {timedelta(seconds=data['elapsed_seconds'] or 0)} · {metrics} · 下次预计运行 {local(task.next_run_at)}")
    report(db, task, message, 'run_summary', details=data)


async def usage_history(repo, task_id, limit=20, offset=0):
    await repo.ensure_schema()
    runs = m.CrawlerTaskRun
    async with repo.sessions() as db:
        if not await db.get(m.CrawlerTask, task_id):
            raise KeyError(task_id)
        total = await db.scalar(select(func.count()).select_from(runs).where(runs.task_id == task_id))
        rows = list(await db.scalars(select(runs).where(runs.task_id == task_id)
                          .order_by(runs.run_number.desc()).limit(limit).offset(offset)))
        live = [row.run_number for row in rows if not row.summary_json]
        counts = await run_totals(db, task_id, live) if live else {}
        return dict(items=[run_summary(row, counts.get(row.run_number, (0, 0, 0))) for row in rows],
                    total=total, limit=limit, offset=offset)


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
        hits = m.CrawlerQueryHit
        candidates = await db.scalar(select(func.count(func.distinct(hits.content_id))).where(
            hits.task_id == task_id, hits.run_number == run))
        detail_requests = sum(int(item['attempts']) for item in items if item['purpose'] in ('detail', 'refresh'))
        no_place = sum(int(item['attempts'] - item['new_place']) for item in items if item['purpose'] == 'metadata')
        unrelated = images = None
        if candidates and task.platform in ('xhs', 'dy', 'wb'):
            from database.task_mapping import TABLES
            model, _, field = TABLES[task.platform]
            first_hits = select(hits.content_id).where(hits.task_id == task_id, hits.run_number == run, hits.first_hit.is_(True))
            media = (await db.execute(select(model.image_object_keys, model.video_preview_key).where(
                getattr(model, field).in_(first_hits), model.bird_category == '其他无关'))).all()
            unrelated = len(media)
            images = sum(len(json.loads(keys or '[]')) + int(bool(preview)) for keys, preview in media)
        counts = await run_totals(db, task_id, [run]) if not row.summary_json else {}
        incidents = json.loads(row.incidents_json or '{}')
        return dict(**run_summary(row, counts.get(run, (0, 0, 0))), items=items,
                    candidates=candidates or (0 if row.intake_json else None), detail_requests=detail_requests,
                    metadata_without_place=no_place, unrelated=unrelated, unrelated_images=images,
                    exceptions=list(incidents.get('error', {}).values()))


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
