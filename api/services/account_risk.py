"""Durable account restrictions, independent of login and task account assignment."""
import json
from contextvars import ContextVar

from sqlalchemy import select

from database import task_models as m
from .task_store import public, report, uid, utcnow

reviewing_request = ContextVar("reviewing_platform_request", default=False)
BLOCKING_STATES = {"verification", "login_expired", "rate_limited", "restricted", "access_check"}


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
        elif (evidence or {}).get("source") == "operator":
            db.add(m.CrawlerRiskEvent(event_id=uid(), account_id=account_id,
                state="review", reason="人工更新限制记录", resolved_at=utcnow(), resolution=reason,
                evidence_json=json.dumps({"event_id": event.event_id,
                    "previous_reason": event.reason,
                    "previous_restriction_until": event.restriction_until.isoformat() if event.restriction_until else None})))
            event.reason, event.restriction_until = reason, restriction_until
        if account.risk_state != "restricted" or state == "restricted":
            account.risk_state, account.risk_reason = state, reason
        account.risk_updated_at = utcnow()
        if restriction_until or (evidence or {}).get("source") == "operator":
            account.restriction_until = restriction_until
        if state == "login_expired":
            account.login_status = "expired"
        busy_tasks = set(await db.scalars(select(m.CrawlerTaskShard.task_id).where(
            m.CrawlerTaskShard.account_id == account_id, m.CrawlerTaskShard.lease_token.is_not(None))))
        for task in await db.scalars(select(m.CrawlerTask)):
            if account_id not in json.loads(task.account_ids_json) and task.task_id not in busy_tasks:
                continue
            events = json.loads(task.risk_event_ids_json)
            if event.event_id not in events:
                task.risk_event_ids_json = json.dumps([*events, event.event_id])
                report(db, task, reason, "account_risk", "warning", details={
                    "risk_event_id": event.event_id, "account_id": account_id, "state": state})
            task.next_run_at, task.last_error = None, reason
            if retain_session and task.task_id == task_id:
                continue
            if task.status in ("queued", "running", "awaiting_login", "pausing"):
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
        return [public(row) for row in await db.scalars(select(m.CrawlerRiskEvent).where(
            m.CrawlerRiskEvent.account_id == account_id).order_by(m.CrawlerRiskEvent.created_at.desc()).limit(200))]


async def resolve(repo, account_id, note, *, event_id=None):
    async with repo.write() as db:
        account = await db.get(m.CrawlerAccount, account_id)
        if not account:
            raise KeyError(account_id)
        rows = list(await db.scalars(select(m.CrawlerRiskEvent).where(
            m.CrawlerRiskEvent.account_id == account_id, m.CrawlerRiskEvent.resolved_at.is_(None))))
        selected = [row for row in rows if not event_id or row.event_id == event_id]
        now = utcnow()
        if any(row.restriction_until and row.restriction_until > now for row in selected):
            raise ValueError("登记的限制期限尚未结束，请核对平台通知")
        ids = {row.event_id for row in selected}
        for row in selected:
            row.resolved_at, row.resolution = now, note
        remaining = [row for row in rows if row.event_id not in ids]
        account.risk_state = remaining[-1].state if remaining else "clear"
        account.risk_reason = remaining[-1].reason if remaining else None
        account.risk_updated_at = now
        if not remaining:
            account.restriction_until = account.cooldown_until = None
        for task in await db.scalars(select(m.CrawlerTask)):
            before = json.loads(task.risk_event_ids_json)
            after = [key for key in before if key not in ids]
            if before != after:
                task.risk_event_ids_json = json.dumps(after)
                report(db, task, "账号风险处理结果已登记，任务可由用户继续", "risk_review",
                       details={"account_id": account_id, "event_ids": sorted(ids), "note": note})
        return public(account, {"encrypted_cookies"})


async def review(repo, account_id, request):
    if request.action == "clear":
        return await resolve(repo, account_id, request.note)
    until = request.restriction_until
    if until:
        from datetime import timezone
        until = until.astimezone(timezone.utc).replace(tzinfo=None)
    await record(repo, account_id, request.state, request.note, restriction_until=until,
                 evidence={"source": "operator"})
    async with repo.sessions() as db:
        return public(await db.get(m.CrawlerAccount, account_id), {"encrypted_cookies"})
