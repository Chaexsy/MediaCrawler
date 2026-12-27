"""Durable account restrictions, independent of login and task account assignment."""
import json
import os
from contextvars import ContextVar

from sqlalchemy import select

from database import task_models as m
from .task_errors import current_operation, failure_context
from .task_store import public, report, uid, utcnow

reviewing_request = ContextVar("reviewing_platform_request", default=None)
BLOCKING_STATES = ("verification", "login_expired", "access_check", "rate_limited", "restricted")


async def pending_events(db, account_id):
    return list(await db.scalars(select(m.CrawlerRiskEvent).where(
        m.CrawlerRiskEvent.account_id == account_id, m.CrawlerRiskEvent.resolved_at.is_(None)
    )))


def apply_pending(account, rows):
    primary = max(rows, key=lambda row: BLOCKING_STATES.index(row.state), default=None)
    account.risk_state = primary.state if primary else "clear"
    account.risk_reason = primary.reason if primary else None
    account.risk_updated_at = utcnow()
    account.restriction_until = max((row.restriction_until for row in rows if row.restriction_until), default=None)
    account.cooldown_until = max((row.restriction_until for row in rows
                                  if row.state == "rate_limited" and row.restriction_until), default=None)


async def record(repo, account_id, state, reason, *, task_id=None, shard_id=None,
                 evidence=None, restriction_until=None, retain_session=False):
    async with repo.write() as db:
        account = await db.get(m.CrawlerAccount, account_id)
        if not account:
            raise KeyError(account_id)
        event = await db.scalar(select(m.CrawlerRiskEvent).where(
            m.CrawlerRiskEvent.account_id == account_id,
            m.CrawlerRiskEvent.state == state, m.CrawlerRiskEvent.resolved_at.is_(None),
        ).order_by(m.CrawlerRiskEvent.created_at.desc()).limit(1))
        if not event:
            event = m.CrawlerRiskEvent(event_id=uid(), account_id=account_id, task_id=task_id,
                shard_id=shard_id, state=state, reason=reason,
                evidence_json=json.dumps(evidence or {}), restriction_until=restriction_until)
            db.add(event)
        elif (evidence or {}).get("source") == "operator" and state != "rate_limited":
            db.add(m.CrawlerRiskEvent(event_id=uid(), account_id=account_id,
                state="review", reason="人工更新限制记录", resolved_at=utcnow(), resolution=reason,
                evidence_json=json.dumps({"event_id": event.event_id,
                    "previous_reason": event.reason,
                    "previous_restriction_until": event.restriction_until.isoformat() if event.restriction_until else None})))
            event.reason = reason
            if restriction_until is not None:
                event.restriction_until = restriction_until
        elif restriction_until and (not event.restriction_until or restriction_until > event.restriction_until):
            event.restriction_until, event.reason = restriction_until, reason
            event.evidence_json = json.dumps(evidence or {})
        if state == "rate_limited":
            account.rate_limit_attempts += 1
            if account.cooldown_until and (not event.restriction_until or event.restriction_until < account.cooldown_until):
                event.restriction_until = account.cooldown_until
        await db.flush()
        apply_pending(account, await pending_events(db, account_id))
        if state == "login_expired":
            account.login_status = "expired"
        from .source_control import members
        affected = await members(db, account)
        busy_tasks = set(await db.scalars(select(m.CrawlerTaskShard.task_id).where(
            m.CrawlerTaskShard.account_id.in_(affected), m.CrawlerTaskShard.lease_token.is_not(None))))
        trigger = await db.get(m.CrawlerTaskShard, shard_id) if shard_id and task_id else None
        for task in await db.scalars(select(m.CrawlerTask).where(m.CrawlerTask.platform == account.platform)):
            if not affected.intersection(json.loads(task.account_ids_json)) and task.task_id not in busy_tasks:
                continue
            events = json.loads(task.risk_event_ids_json)
            message = reason
            if (trigger and task.task_id == task_id == trigger.task_id and trigger.account_id == account_id
                    and task.purpose == "crawl" and state != "verification"):
                from .task_notice import enqueue

                operation = current_operation.get()
                message = trigger.last_error = failure_context(task, trigger, reason, operation)
                if event.event_id not in events and (not events or task.error_code == "verification"):
                    enqueue(db, task, trigger, state, operation=operation, until=event.restriction_until,
                            http_status=(evidence or {}).get("http_status"))
            if event.event_id not in events:
                if task.task_id == task_id and trigger:
                    from .collection_diagnostics import record_incident
                    await record_incident(db, task, 'verification' if state == 'verification' else 'error',
                                          event.event_id, reason)
                task.risk_event_ids_json = json.dumps([*events, event.event_id])
                report(db, task, message, "account_risk", "warning", details={
                    "risk_event_id": event.event_id, "account_id": account_id, "state": state})
            task.last_error = message
            task.error_code = state
            if retain_session and task.task_id == task_id and json.loads(task.risk_event_ids_json) == [event.event_id]:
                continue
            scheduled = task.status in ('draft', 'completed') and task.next_run_at is not None
            task.next_run_at = task.schedule_planned_at = None
            if scheduled or task.status in ("queued", "running", "awaiting_login", "pausing"):
                task.control_requested = "pause"
                for shard in await repo.shards(db, task.task_id):
                    if not shard.lease_token and shard.status not in ("completed", "skipped"):
                        shard.status = "paused"
                await repo.aggregate(db, task)
        return event.event_id


async def events(repo, account_id):
    await repo.ensure_schema()
    async with repo.sessions() as db:
        if not await db.get(m.CrawlerAccount, account_id):
            raise KeyError(account_id)
        affected = {}
        for tid, name, ids in await db.execute(select(m.CrawlerTask.task_id, m.CrawlerTask.name,
                                                      m.CrawlerTask.risk_event_ids_json).where(
                m.CrawlerTask.risk_event_ids_json != "[]")):
            for event_id in json.loads(ids):
                affected.setdefault(event_id, []).append({"task_id": tid, "name": name})
        return [{**public(row), "affected_tasks": affected.get(row.event_id, [])}
                for row in await db.scalars(select(m.CrawlerRiskEvent).where(
            m.CrawlerRiskEvent.account_id == account_id).order_by(
                m.CrawlerRiskEvent.resolved_at.is_not(None), m.CrawlerRiskEvent.created_at.desc()
            ).limit(200))]


async def resolve(repo, account_id, note, *, event_id=None):
    async with repo.write() as db:
        account = await db.get(m.CrawlerAccount, account_id)
        if not account:
            raise KeyError(account_id)
        rows = await pending_events(db, account_id)
        if not event_id and len(rows) > 1:
            raise ValueError("请逐项选择并确认待处理的风险事件")
        selected = [row for row in rows if not event_id or row.event_id == event_id]
        if not selected:
            raise ValueError("风险事件已处理或不存在，请刷新后核对")
        now = utcnow()
        if any(row.state == "rate_limited" for row in selected) and account.cooldown_until and account.cooldown_until > now:
            raise ValueError("限频等待期限尚未结束，请核对平台通知")
        if any(row.restriction_until and row.restriction_until > now for row in selected):
            raise ValueError("登记的限制期限尚未结束，请核对平台通知")
        if not reviewing_request.get() and selected[0].state == "verification" and selected[0].shard_id:
            original = await db.get(m.CrawlerTaskShard, selected[0].shard_id)
            if original and original.lease_token and original.account_id == account_id:
                raise ValueError("请在原验证窗口检查并继续，或先暂停任务并等待分片退出")
        if reviewing_request.get():
            if (reviewing_request.get() != event_id or len(rows) != 1 or selected[0].state != "verification"):
                raise ValueError("账号风险状态已变化，无法通过本次验证解除")
            shard = await db.get(m.CrawlerTaskShard, selected[0].shard_id)
            if (not shard or shard.account_id != account_id or not shard.lease_token
                    or shard.lease_token != os.getenv("MEDIACRAWLER_LEASE")):
                raise ValueError("原验证分片已退出")
            task = await db.get(m.CrawlerTask, shard.task_id)
            if (task.control_requested or account_id not in json.loads(task.account_ids_json)
                    or json.loads(task.risk_event_ids_json) != [event_id]
                    or task.authorization_until and task.authorization_until <= now):
                raise ValueError("任务已暂停或账号配置已变化")
            from .source_control import task_block
            if reason := await task_block(db, task, account_ids=[account_id], check_budget=False, check_risk=False):
                raise ValueError(reason)
        ids = {row.event_id for row in selected}
        for row in selected:
            row.resolved_at, row.resolution = now, note
        remaining = [row for row in rows if row.event_id not in ids]
        apply_pending(account, remaining)
        for task in await db.scalars(select(m.CrawlerTask)):
            before = json.loads(task.risk_event_ids_json)
            after = [key for key in before if key not in ids]
            if before != after:
                task.risk_event_ids_json = json.dumps(after)
                if task.error_code in BLOCKING_STATES:
                    pending = await db.get(m.CrawlerRiskEvent, after[-1]) if after else None
                    task.error_code = pending.state if pending else None
                    task.last_error = pending.reason if pending else "风险已复核，任务仍需手动继续" if task.status == "paused" else None
                message = "已登记处理结果，仍有其他待处理事件" if after else "账号风险处理结果已登记"
                report(db, task, message, "risk_review",
                       details={"account_id": account_id, "event_ids": sorted(ids), "note": note})
        return public(account, {"encrypted_cookies"})


async def review(repo, account_id, request):
    if request.action == "clear":
        return await resolve(repo, account_id, request.note, event_id=request.event_id)
    until = request.restriction_until
    if until:
        from datetime import timezone
        until = until.astimezone(timezone.utc).replace(tzinfo=None)
    await record(repo, account_id, request.state, request.note, restriction_until=until,
                 evidence={"source": "operator"})
    async with repo.sessions() as db:
        return public(await db.get(m.CrawlerAccount, account_id), {"encrypted_cookies"})
