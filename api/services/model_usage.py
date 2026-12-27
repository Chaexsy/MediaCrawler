"""Daily model counters shared by intake and subsequent governance reviews."""
import json
from datetime import timedelta

from database.task_models import RuntimeHeartbeat
from .task_store import iso, utcnow

INSTANCE = "bird-model-usage"
WINDOW = 90
BEIJING = timedelta(hours=8)


def empty_day():
    return dict(calls=0, prompt_tokens=0, completion_tokens=0, total_tokens=0, incomplete_calls=0)


async def ensure_meter(db):
    # Keep the rolling counters separate from the size-limited diagnostic log.
    meter = await db.get(RuntimeHeartbeat, INSTANCE)
    if meter is None:
        meter = RuntimeHeartbeat(instance=INSTANCE, role="model-usage", started_at=utcnow(),
                                 accepting_tasks=False, environment_json="{}")
        db.add(meter)
    return meter


async def record(db, requests):
    """Caller holds repo.write(). Requests without a response still count as attempts."""
    meter = await ensure_meter(db)
    days = json.loads(meter.environment_json)
    for usage in requests:
        started = usage.get("requested_at")
        if started is None:
            continue
        meter.started_at = min(meter.started_at, started)
        key = (started + BEIJING).date().isoformat()
        day = days.setdefault(key, empty_day())
        day["calls"] += 1
        prompt = usage.get("prompt_tokens", 0)
        completion = usage.get("completion_tokens", 0)
        day["prompt_tokens"] += prompt
        day["completion_tokens"] += completion
        day["total_tokens"] += usage.get("total_tokens", prompt + completion)
        if "prompt_tokens" not in usage or "completion_tokens" not in usage:
            day["incomplete_calls"] += 1
        if usage.get("images"):
            day["vision_calls"] = day.get("vision_calls", 0) + 1
            day["image_count"] = day.get("image_count", 0) + int(usage["images"])
    meter.seen_at = utcnow()
    cutoff = (meter.seen_at + BEIJING).date() - timedelta(days=WINDOW - 1)
    meter.environment_json = json.dumps({key: value for key, value in days.items() if key >= cutoff.isoformat()})


async def snapshot(db):
    meter = await db.get(RuntimeHeartbeat, INSTANCE)
    if not meter:
        return {"started_at": None, "by_day": []}
    days = json.loads(meter.environment_json)
    today = (utcnow() + BEIJING).date()
    start = max((meter.started_at + BEIJING).date(), today - timedelta(days=WINDOW - 1))
    rows = []
    for offset in range((today - start).days + 1):
        key = (start + timedelta(days=offset)).isoformat()
        rows.append({"date": key, **days.get(key, empty_day())})
    return {"started_at": iso(meter.started_at), "by_day": rows}
