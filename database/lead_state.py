"""Versioned observations, separate from first admission and quota accounting."""
import json
import os
import time
from contextvars import ContextVar
from dataclasses import dataclass

from sqlalchemy import select

from api.services import source_control
from api.services.task_store import utcnow
from config.regions import note_region
from database import task_models as m

FRESH_US = 6 * 3600 * 1_000_000
OPEN_STATES = ("pending", "review", "verified")
PRIVATE_FIELDS = {"observed_us", "observed_source", "observed_grant", "last_response_id", "reusable_detail", "text_sha256"}
PROTECTED = PRIVATE_FIELDS | {
    "id", "add_ts", "last_modify_ts", "lead_status", "withdrawn", "content_version",
    "image_object_keys", "video_object_key", "video_preview_key", "video_preview_source", "media_status", "media_updated_at",
}
BUSINESS_FIELDS = {
    "title", "desc", "content", "time", "create_time", "location", "app_location_label", "province", "city",
    "region_source", "ip_location", "nickname", "image_list", "video_url", "cover_url", "note_download_url",
    "video_download_url", "type", "aweme_type", "tag_list",
}
CLAIM_WORDS = ("已找到主人", "已找到失主", "已认领", "已被认领", "已回家", "已归家")


@dataclass(frozen=True, repr=False)
class Observation:
    lease: str
    source_id: str
    grant: int
    received_us: int
    response_id: str | None


latest = ContextVar("latest_business_response", default=None)
refreshing = ContextVar("status_refresh", default=False)


class RefreshExhausted(BaseException):
    """Only the optional refresh should end when its own allowance runs out."""


def explicit_withdrawal(raw):
    return any(str(raw.get(key)).lower() in ("true", "1") for key in ("withdrawn", "is_deleted"))


def stamp(item, raw, *, complete=True):
    if not os.getenv("MEDIACRAWLER_LEASE"):
        return
    item["_observation"] = raw.get("_observation", latest.get())
    item["_complete"] = complete
    item["_media_raw"] = raw
    if explicit_withdrawal(raw):
        item["withdrawn"] = True


async def grant(db, task, shard, *, operation=None):
    from database.task_mapping import BoundaryExit

    account = await db.get(m.CrawlerAccount, shard.account_id)
    source = await db.get(m.CrawlerSource, account.source_id) if account and account.source_id else None
    now = utcnow()
    operations = {task.crawler_type}
    if operation:
        operations.add(operation)
    if (source_control.account_block(account, source, task.platform, operations, now, check_budget=False)
            or task.authorization_until and task.authorization_until <= now):
        raise BoundaryExit("authorization")
    if task.risk_event_ids_json != "[]" or await db.scalar(select(m.CrawlerAccount.account_id).where(
            m.CrawlerAccount.source_id == source.source_id, m.CrawlerAccount.risk_state != "clear").limit(1)):
        raise BoundaryExit("risk_wait")
    return source


def same_scope(row, source):
    return row.observed_source == source.source_id and row.observed_grant == source.version


def reusable(row, source, now_us):
    return (row and same_scope(row, source) and row.reusable_detail and row.observed_us
            and 0 <= now_us - row.observed_us < FRESH_US and not row.withdrawn
            and row.lead_status in OPEN_STATES and "detail" in json.loads(source.operations_json))


def change(db, row, platform, identity, fields, reason, *, task_id=None, response_id=None):
    row.content_version = (row.content_version or 0) + 1
    row.last_modify_ts = max(int(time.time() * 1000), (row.last_modify_ts or 0) + 1)
    db.add(m.CrawlerContentChange(
        platform=platform, result_id=row.id, content_id=identity, version=row.content_version,
        task_id=task_id, response_id=response_id, fields_json=json.dumps(sorted(fields)),
        status=row.lead_status, reason=reason,
    ))


def meaningful_change(field, before, after):
    if field.endswith("_url") or field == "image_list":
        # Ignore expiring delivery parameters when the underlying media is unchanged.
        def paths(value):
            return [part.partition("?")[0] for part in (value or "").split(",")]
        return paths(before) != paths(after)
    return str(before or "") != str(after or "")


async def observe(db, task, shard, model, identity, item, row, *, allow_insert):
    """Apply a valid response once. Missing data and transient errors never retract a lead."""
    source = await grant(db, task, shard)
    evidence = item.get("_observation")
    if isinstance(evidence, Observation):
        if (evidence.lease, evidence.source_id, evidence.grant) != (shard.lease_token, source.source_id, source.version):
            from database.task_mapping import BoundaryExit
            raise BoundaryExit("authorization")
        received, response_id = evidence.received_us, evidence.response_id
    else:
        received, response_id = int(item.get("_observed_us") or time.time_ns() // 1000), None
    withdrawn = explicit_withdrawal(item)
    if row is not None:
        imported_only = not row.observed_us and await db.get(m.ContentSource, (task.platform, identity, 'workbuddy'))
        previous_us = 0 if imported_only else row.observed_us or (row.last_modify_ts or 0) * 1000
        if received <= previous_us or row.withdrawn:
            return None
        updated = int(item.get("last_update_time") or 0)
        if updated and updated < (getattr(row, "last_update_time", None) or 0):
            return None
    elif not allow_insert or withdrawn:
        return None

    is_new = row is None
    previous = {} if is_new else {c.key: getattr(row, c.key) for c in model.__table__.columns}
    values = {k: json.dumps(v, ensure_ascii=False) if isinstance(v, (list, dict)) else v
              for k, v in item.items() if k in model.__table__.c and k not in PROTECTED and not k.startswith("bird_")}
    if not is_new:
        if not item.get("_complete", True):
            for field in ('content', 'title', 'desc'):
                if previous.get(field):
                    values.pop(field, None)
        values = {k: v for k, v in values.items() if v not in (None, "", "None")}
        if previous.get("source_keyword"):
            values.pop("source_keyword", None)
        if not values.get("last_update_time"):
            values.pop("last_update_time", None)
        if values.get("location") and values["location"] != previous.get("location"):
            values.setdefault("app_location_label", None)
    values.update(note_region(values, previous))
    if is_new:
        row = model(add_ts=received // 1000, lead_status="pending", content_version=0, withdrawn=False, **values)
        db.add(row)
    if not withdrawn and (values.get("desc") or values.get("content")):
        # A full response can confirm an earlier excerpt even if its text is unchanged.
        row._observed_text_complete = item.get("_complete", True)
    if is_new:
        await db.flush()
    from database.workbuddy import online_observation
    keywords = [item.get('source_keyword')]
    if task.crawler_type == 'search':
        keywords.append(shard.target)
    first_online = await online_observation(db, task.platform, identity, row, previous, values, utcnow(), keywords)
    if (is_new or first_online) and not withdrawn and json.loads(task.storage_json).get('enable_media'):
        from api.services.media_store import enqueue
        enqueue(db, task, shard, source, row, item.get('_media_raw', item))
    changed = {key for key in BUSINESS_FIELDS.intersection(values)
               if meaningful_change(key, previous.get(key), values[key])}
    conflict = row.lead_status == 'review' and previous.get('lead_status') == 'pending'
    if conflict:
        changed.add('lead_status')
    if withdrawn:
        changed = {"withdrawn", "lead_status"}
        row.withdrawn = True
        row.lead_status = "withdrawn"
    else:
        for key, value in values.items():
            setattr(row, key, value)
        if changed.intersection({"title", "desc", "content"}) and row.lead_status in OPEN_STATES:
            text = "\n".join(str(getattr(row, k, "") or "") for k in ("title", "desc", "content"))
            if any(word in text for word in CLAIM_WORDS) and row.lead_status != "review":
                row.lead_status = "review"
                changed.add("lead_status")
    row.observed_us, row.last_response_id = received, response_id
    row.observed_source, row.observed_grant = source.source_id, source.version
    # A partial response must not confer a new permission scope on retained fields.
    inherited = any(previous.get(k) and not values.get(k) for k in BUSINESS_FIELDS)
    safe_scope = not inherited or (previous.get("observed_source") == source.source_id
                                   and previous.get("observed_grant") == source.version
                                   and previous.get("reusable_detail"))
    row.reusable_detail = bool(not withdrawn and safe_scope and item.get("_complete", True)
                               and (item.get("desc") or item.get("content")))
    if is_new or changed:
        reason = "平台明确撤回" if withdrawn else ("首次收录" if is_new else "原帖内容更新")
        if row.lead_status == "review" and "lead_status" in changed:
            reason += '，来源信息有差异，待核实' if conflict else '，原帖提到认领或归家，待核实'
        change(db, row, task.platform, identity, changed, reason, task_id=task.task_id, response_id=response_id)
    return row


async def query_hits(db, task, shard, ids):
    if task.crawler_type != "search" or refreshing.get():
        return {}
    hit = m.CrawlerQueryHit
    keys = dict(task_id=task.task_id, run_number=task.run_number, shard_id=shard.shard_id)
    rows = {r.content_id: r for r in await db.scalars(select(hit).filter_by(**keys).where(hit.content_id.in_(ids)))}
    for identity in set(ids) - rows.keys():
        rows[identity] = hit(**keys, content_id=identity)
        db.add(rows[identity])
    return rows
