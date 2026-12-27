"""Persistent daily slots use Beijing wall time. Queue timestamps are naive UTC."""
import json
from datetime import datetime, timedelta, timezone

from config.task_filters import LOCAL_TIME


def next_daily(times, after):
    local = after.replace(tzinfo=timezone.utc).astimezone(LOCAL_TIME)
    for text in times:
        hour, minute = map(int, text.split(':'))
        slot = local.replace(hour=hour, minute=minute, second=0, microsecond=0)
        if slot > local:
            return slot.astimezone(timezone.utc).replace(tzinfo=None)
    hour, minute = map(int, times[0].split(':'))
    tomorrow = (local + timedelta(days=1)).replace(hour=hour, minute=minute, second=0, microsecond=0)
    return tomorrow.astimezone(timezone.utc).replace(tzinfo=None)


def earliest(task):
    end = task.last_round_end
    # Starting a fresh run discards the unfinished round. Resuming it never checks this limit.
    if task.started_at and task.finished_at and (not end or task.started_at > end):
        end = task.finished_at
    if task.min_interval_minutes and end:
        return end + timedelta(minutes=task.min_interval_minutes)


def armed(task):
    # Legacy clients arm a fixed interval by starting their first run.
    return bool(task.schedule_enabled or (task.schedule_enabled is None and task.schedule_interval_minutes))


def plan(task, anchor, *, running=False):
    task.schedule_planned_at = task.next_run_at = None
    if not armed(task):
        return
    if task.schedule_times_json:
        task.schedule_planned_at = next_daily(json.loads(task.schedule_times_json), anchor)
        if not running:
            task.next_run_at = max(task.schedule_planned_at, earliest(task) or anchor)
    elif task.schedule_interval_minutes:
        task.next_run_at = anchor + timedelta(minutes=task.schedule_interval_minutes)
        task.schedule_planned_at = task.next_run_at


def after_completion(task, now):
    task.last_round_end = now
    if not armed(task) or task.risk_event_ids_json != '[]' or (
        task.total_quota is not None and task.content_count >= task.total_quota
    ):
        task.next_run_at = task.schedule_planned_at = None
        return
    if task.schedule_times_json:
        if not task.schedule_planned_at:
            plan(task, task.started_at)
        task.next_run_at = max(task.schedule_planned_at, earliest(task))
    elif task.next_run_at is None:
        plan(task, task.started_at)


def update(task, configuration, *, explicit):
    fields = ('schedule_times_json', 'min_interval_minutes', 'schedule_interval_minutes')
    if all(getattr(task, field) == configuration[field] for field in fields):
        return False
    for field in fields:
        setattr(task, field, configuration[field])
    task.schedule_enabled = False if explicit else None
    task.next_run_at = task.schedule_planned_at = None
    return True
