"""Lease-aware checkpoint and storage hooks. CLI crawls have no lease and skip these hooks."""

import hashlib
import json
import os
import time
from contextvars import ContextVar
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import func, select
from database import models as r, task_models as m, lead_state
from api.services.task_store import get_task_repository, report, utcnow

TABLES = {
    "xhs": (r.XhsNote, r.XhsNoteComment, "note_id"),
    "dy": (r.DouyinAweme, r.DouyinAwemeComment, "aweme_id"),
    "wb": (r.WeiboNote, r.WeiboNoteComment, "note_id"),
    "tieba": (r.TiebaNote, r.TiebaComment, "note_id"),
}


_page_metrics = ContextVar("crawler_page_metrics", default=None)


def begin_page():
    metrics = {"saved": 0, "duplicates": 0, "time": 0, "location": 0, "unavailable": 0}
    _page_metrics.set(metrics)
    return metrics


def count_page(key):
    metrics = _page_metrics.get()
    if metrics is not None:
        metrics[key] += 1


class BoundaryExit(BaseException):
    def __init__(self, outcome):
        self.outcome = outcome


class PageProgress:
    """Stop stalled pagination before a repeated page can start more work."""

    def __init__(self, cursor=None):
        self.cursors = {str(cursor)} if cursor is not None else set()
        self.pages = set()

    def check(self, ids=(), *, cursor=None, more=False):
        if not active():
            return
        keys = sorted({str(value) for value in ids if value})
        if more:
            if not keys or cursor in (None, "") or str(cursor) in self.cursors:
                raise BoundaryExit("pagination_stalled")
            self.cursors.add(str(cursor))
        if keys:
            signature = hashlib.sha256(json.dumps(keys).encode()).digest()
            if signature in self.pages:
                raise BoundaryExit("pagination_stalled")
            self.pages.add(signature)


def active():
    return bool(os.environ.get("MEDIACRAWLER_LEASE"))


@asynccontextmanager
async def ownership(*, recording_response=False):
    repo = get_task_repository()
    async with repo.write() as db:
        shard = await db.scalar(
            select(m.CrawlerTaskShard).where(
                m.CrawlerTaskShard.lease_token == os.environ["MEDIACRAWLER_LEASE"]
            )
        )
        if not shard:
            raise BoundaryExit("lost")
        task = await db.get(m.CrawlerTask, shard.task_id)
        # An in-flight response can still impose a longer restriction after a pause.
        if task.control_requested and not recording_response:
            raise BoundaryExit("controlled")
        yield db, task, shard


async def boundary():
    if active():
        async with ownership():
            pass


async def pending_images(get_downloader):
    import config
    if active() and config.ENABLE_GET_MEDIA:
        from api.services.media_store import drain
        await drain(get_downloader)


def scope_key(stage, subject):
    return stage + ":" + hashlib.sha256(str(subject).encode()).hexdigest()


async def progress(stage, subject=""):
    if not active():
        return {}
    async with ownership() as (db, task, shard):
        row = await db.scalar(
            select(m.CrawlerCheckpoint).where(
                m.CrawlerCheckpoint.shard_id == shard.shard_id,
                m.CrawlerCheckpoint.scope == scope_key(stage, subject),
            )
        )
        return json.loads(row.payload_json) if row else {}


async def checkpoint(stage, subject="", **state):
    if not active():
        return
    async with ownership() as (db, task, shard):
        key = scope_key(stage, subject)
        row = await db.scalar(
            select(m.CrawlerCheckpoint).where(
                m.CrawlerCheckpoint.shard_id == shard.shard_id, m.CrawlerCheckpoint.scope == key
            )
        )
        if not row:
            row = m.CrawlerCheckpoint(
                task_id=task.task_id, shard_id=shard.shard_id, scope=key, boundary=stage
            )
            db.add(row)
        task.checkpoint_version += 1
        shard.last_progress_at = utcnow()
        row.version, row.payload_json = task.checkpoint_version, json.dumps(state)
        task.current_target = shard.target
        for key in ("page", "offset", "cursor", "since_id", "search_id"):
            if key in state:
                setattr(task, "current_" + key, state[key])
                if stage in ("search", "creator"):
                    setattr(shard, "current_" + key, state[key])
        if stage in ("search", "creator"):
            metrics = state.get("metrics")
            if (metrics is not None or state.get("done")) and not state.get("stop_reason"):
                task.last_page_at = shard.last_progress_at
                account = await db.get(m.CrawlerAccount, shard.account_id)
                account.last_business_at = task.last_page_at
            page_label = f"第 {state['completed_page']} 页" if "completed_page" in state else "本页"
            message = (
                f"{page_label}：新增 {metrics['saved']}，重复 {metrics['duplicates']}，"
                f"时间排除 {metrics['time']}，地点排除 {metrics['location']}，"
                f"详情未获取 {state.get('unavailable', metrics.get('unavailable', 0))}"
                if metrics else
                f"已提交分页断点 {task.checkpoint_version}，累计内容 {task.content_count}，评论 {task.comment_count}"
            )
            if state.get("stop_reason") == "repeated_page":
                message = "平台连续三次返回相同结果页，结束当前关键词并切换下一分片"
            report(
                db,
                task,
                message,
                "checkpoint",
                shard=shard.shard_id,
            )


async def comment_full(db, task, content_id):
    if task.total_comment_quota is not None and task.comment_count >= task.total_comment_quota:
        return True
    settings = json.loads(task.storage_json)
    if settings.get("comment_per_round") and task.round_comments >= settings["comment_per_round"]:
        return True
    if content_id and settings.get("comment_per_post"):
        mapping = m.CrawlerTaskCommentMap
        count = await db.scalar(select(func.count()).select_from(mapping).where(
            mapping.task_id == task.task_id, mapping.run_number == task.run_number,
            mapping.content_id == str(content_id)))
        return count >= settings["comment_per_post"]
    return False


async def full(kind, content_id=None):
    if not active():
        return False
    async with ownership() as (db, task, _):
        if kind == "comment":
            return await comment_full(db, task, content_id)
        return task.total_quota is not None and task.content_count >= task.total_quota


async def admitted(content_id):
    if not active():
        return True
    async with ownership() as (db, task, shard):
        mapping = m.CrawlerTaskContentMap
        query = select(mapping.id).where(mapping.task_id == task.task_id, mapping.platform == task.platform,
                                         mapping.content_id == str(content_id))
        if task.platform in ("xhs", "dy", "wb"):
            if json.loads(task.storage_json).get('exclude_irrelevant'):
                from database import content_intake
                source = await lead_state.grant(db, task, shard)
                marker = await db.get(content_intake.Marker, content_intake.scope(task.platform, content_id, source))
                if marker and content_intake.matches(marker, {}):
                    return False
            model, _, key = TABLES[task.platform]
            query = query.join(model, getattr(model, key) == mapping.content_id).where(
                model.withdrawn.is_(False), model.lead_status.in_(lead_state.OPEN_STATES))
        return bool(await db.scalar(query))


@dataclass
class DetailHistory:
    known: set
    completed: set
    apply: bool
    cached: set
    refresh: set
    closed: set


async def detail_history(ids):
    """Look up a page under the existing source lease. Never pass a previous session to a new client."""
    ids = {str(key) for key in ids if key}
    async with ownership() as (db, task, shard):
        source = await lead_state.grant(db, task, shard)
        settings = json.loads(task.storage_json)
        mapping = m.CrawlerTaskContentMap
        known = set(await db.scalars(select(mapping.content_id).where(
            mapping.task_id == task.task_id, mapping.platform == task.platform, mapping.content_id.in_(ids))))
        scopes = {scope_key("detail", key): key for key in ids}
        markers = await db.execute(select(m.CrawlerCheckpoint.scope, m.CrawlerCheckpoint.payload_json).where(
            m.CrawlerCheckpoint.shard_id == shard.shard_id, m.CrawlerCheckpoint.scope.in_(scopes)))
        completed = {scopes[key] for key, payload in markers if json.loads(payload).get("done")}
        model, _, key = TABLES[task.platform]
        rows = (await db.execute(select(getattr(model, key).label("identity"), model.observed_source,
            model.observed_grant, model.reusable_detail, model.observed_us, model.withdrawn, model.lead_status,
            model.add_ts).where(getattr(model, key).in_(ids)))).all()
        now = time.time_ns() // 1000
        closed = {row.identity for row in rows if row.withdrawn or row.lead_status not in lead_state.OPEN_STATES}
        from api.services.source_control import permits
        can_reuse = permits(await db.get(m.CrawlerAccount, shard.account_id), "detail")
        cached = {row.identity for row in rows if can_reuse and lead_state.reusable(row, source, now)}
        hits = await lead_state.query_hits(db, task, shard, ids)
        for identity in known.intersection(hits):
            hits[identity].admitted = True
        remaining = max(0, settings.get("refresh_budget", 0) - task.refresh_used)
        eligible = known - closed
        due = [row for row in rows if row.identity in eligible and lead_state.same_scope(row, source)
               and (row.observed_us or 0) <= now - lead_state.FRESH_US]
        due.sort(key=lambda row: (row.lead_status != "review", -(row.add_ts or 0), row.observed_us or 0))
        return DetailHistory(known, completed, settings.get("savings_mode") == "apply", cached,
                             {row.identity for row in due[:remaining]}, closed)


async def reuse_detail(platform, identity):
    """A stale cache hint falls back to normal acquisition. A rejected hit still saved a request."""
    result = await save(platform, {TABLES[platform][2]: identity}, reuse=True)
    return result is not None


async def skip_detail(platform, history, identity):
    """Evaluate cached details in original page order so the quota goes to the first eligible hit."""
    if identity in history.closed:
        return True
    if identity not in history.cached:
        return False
    if not history.apply:
        await record_detail_savings(0, 1, 0)
        return False
    return await reuse_detail(platform, identity)


async def refresh_existing(platform, fetch, store):
    """Use an optional, metered detail read for old matches missing from fresh list responses."""
    if not active():
        return
    async with ownership() as (db, task, shard):
        remaining = json.loads(task.storage_json).get("refresh_budget", 0) - task.refresh_used
        if remaining <= 0:
            return
        source = await lead_state.grant(db, task, shard)
        model, _, field = TABLES[platform]
        key = getattr(model, field)
        mapping = m.CrawlerTaskContentMap
        targets = list(await db.scalars(select(key).join(mapping, mapping.content_id == key).where(
            mapping.task_id == task.task_id, mapping.platform == platform,
            model.observed_source == source.source_id, model.observed_grant == source.version,
            model.withdrawn.is_(False), model.lead_status.in_(lead_state.OPEN_STATES),
            model.observed_us <= time.time_ns() // 1000 - lead_state.FRESH_US,
        ).order_by((model.lead_status == "review").desc(), model.add_ts.desc(), model.observed_us).limit(remaining)))
    token = lead_state.refreshing.set(True)
    try:
        for identity in targets:
            from database.content_intake import skip_detail
            if await skip_detail(platform, identity):
                continue
            result = await fetch(identity)
            post = result.get("mblog", {}) if platform == "wb" and result else result
            if not post or str(post.get("id" if platform == "wb" else field)) != identity:
                raise BoundaryExit("invalid_response")
            if platform == "wb" and post.get("longTextContent"):
                post["text"] = post["longTextContent"]
            await store(result)
    except lead_state.RefreshExhausted:
        return
    finally:
        lead_state.refreshing.reset(token)


async def record_detail_savings(duplicates, would_skip, skipped):
    if not (duplicates or would_skip or skipped):
        return
    from api.services.source_control import increment, usage_key
    async with ownership() as (db, task, shard):
        task.duplicate_count += duplicates
        if duplicates:
            run = await db.get(m.CrawlerTaskRun, (task.task_id, task.run_number))
            if run and run.duplicate_count is not None:
                run.duplicate_count += duplicates
        account = await db.get(m.CrawlerAccount, shard.account_id)
        source = await db.get(m.CrawlerSource, account.source_id)
        await increment(db, usage_key(task, shard, source, "detail", utcnow()),
                        would_skip=would_skip, skipped=skipped)


async def allow_metadata(note, missing_place):
    if lead_state.refreshing.get():
        return False
    if not active():
        return True
    from api.services.source_control import METADATA_MISS_LIMIT, account_block, increment, usage_key
    from config.task_filters import rejection_reason

    async with ownership() as (db, task, shard):
        account = await db.get(m.CrawlerAccount, shard.account_id)
        source = await db.get(m.CrawlerSource, account.source_id)
        now = utcnow()
        key = usage_key(task, shard, source, "metadata", now)
        if (not json.loads(task.storage_json).get('enable_metadata', True)
                or account_block(account, source, task.platform, {"metadata"}, now) or source.metadata_misses >= METADATA_MISS_LIMIT
                or task.request_budget is not None and task.requests_used >= task.request_budget):
            await increment(db, key, skipped=1)
            return False
        filters = json.loads(task.filters_json)
        reason = rejection_reason("xhs", note, filters, [], reference_time=task.started_at)
        # A public IP region alone cannot satisfy a missing place or a city filter.
        unnecessary = not missing_place or reason == "发布时间" or (filters.get("city") and not reason)
        if unnecessary:
            await increment(db, key, skipped=1)
            return False
        return True


async def metadata_result(*, matched, new_place, new_ip, failure=None):
    if not active():
        return
    from api.services.source_control import METADATA_MISS_LIMIT, increment, usage_key

    async with ownership(recording_response=True) as (db, task, shard):
        account = await db.get(m.CrawlerAccount, shard.account_id)
        source = await db.get(m.CrawlerSource, account.source_id)
        if failure == 'skipped':
            await increment(db, usage_key(task, shard, source, 'metadata', utcnow()), skipped=1)
            return
        await increment(db, usage_key(task, shard, source, "metadata", utcnow()),
                        matched=int(matched), new_place=int(new_place), ip_only=int(new_ip and not new_place),
                        no_gain=int(not new_place and not new_ip),
                        unmatched=int(not matched and not failure), parse_errors=int(failure == 'parse'),
                        network_errors=int(failure == 'network'))
        if source.metadata_misses >= METADATA_MISS_LIMIT:
            return
        source.metadata_misses = 0 if new_place else source.metadata_misses + 1
        if source.metadata_misses == METADATA_MISS_LIMIT:
            report(db, task, f"连续 {METADATA_MISS_LIMIT} 次补查未新增地点，已暂停此来源的地点补查，请在账号中心复核",
                   "metadata_paused", "warning", shard.shard_id)


async def save(platform, item, comment=False, *, reuse=False):
    """Commit the canonical row, first-hit attribution and shared quota in the same transaction."""
    content_model, comment_model, content_key = TABLES[platform]
    model, mapping, key = (
        (comment_model, m.CrawlerTaskCommentMap, "comment_id")
        if comment
        else (content_model, m.CrawlerTaskContentMap, content_key)
    )
    business_id = str(item.get(key) or "")
    if not business_id:
        return False
    versioned = not comment and platform in ("xhs", "dy", "wb")
    decision = None
    if versioned and not reuse:
        from database import content_intake
        decision = (item.get('_media_raw') or {}).get('_intake_decision')
        if not isinstance(decision, content_intake.Decision):
            decision = await content_intake.prepare(platform, business_id, item)
    async with ownership() as (db, task, shard):
        if platform != task.platform:
            raise BoundaryExit("authorization")
        map_key = "comment_id" if comment else "content_id"
        known = await db.scalar(select(mapping.id).where(
            mapping.task_id == task.task_id, mapping.platform == platform, getattr(mapping, map_key) == business_id))
        count = "comment_count" if comment else "content_count"
        limit = task.total_comment_quota if comment else task.total_quota
        at_limit = limit is not None and getattr(task, count) >= limit
        if versioned:
            row = await db.scalar(select(model).where(getattr(model, key) == business_id).with_for_update())
            hits = await lead_state.query_hits(db, task, shard, [business_id])
            hit = hits.get(business_id)
            if reuse:
                source = await lead_state.grant(db, task, shard, operation="detail")
                if not lead_state.reusable(row, source, time.time_ns() // 1000):
                    return None
                if (json.loads(task.storage_json).get('exclude_irrelevant') and
                        row.bird_category == '其他无关' and not row.bird_review):
                    return None
                from api.services.source_control import increment, usage_key
                await increment(db, usage_key(task, shard, source, "detail", utcnow()), skipped=1)
                item = {c.key: getattr(row, c.key) for c in model.__table__.columns}
                if hit:
                    hit.reused = True
            elif lead_state.refreshing.get() and not known:
                return False
            if platform == "xhs" and not reuse:
                from config.regions import public_ip_location
                item = {**item, "ip_location": public_ip_location(item) or None}
        if not comment:
            from config.task_filters import content_log_title, published_at, rejection_reason

            filters = json.loads(task.filters_json)
            reason = rejection_reason(
                platform,
                item,
                filters,
                json.loads(task.targets_json),
                reference_time=task.started_at,
            )
            if versioned and not reuse:
                if row and (row.bird_method == '人工复核' or row.lead_status in ('verified', 'review')):
                    decision = None
                row = await lead_state.observe(db, task, shard, model, business_id, item, row,
                                               allow_insert=not at_limit and not reason)
                if decision and not reason:
                    await content_intake.annotate(db, task, row, decision)
                if row is not None:
                    shard.last_progress_at = utcnow()
                if not reason and (row is None or row.withdrawn):
                    return False
                if not reason and decision and decision.excluded:
                    from api.services import intake_review
                    source = await lead_state.grant(db, task, shard)
                    await content_intake.remember(db, content_intake.scope(platform, business_id, source), item, decision)
                    await intake_review.count(db, task.task_id, task.run_number, filtered=1)
                    return False
            if reason:
                count_page({"发布时间": "time", "城市或地点": "location"}[reason])
                message = f"内容 {business_id}《{content_log_title(item)}》未通过{reason}筛选"
                if reason == "发布时间":
                    published = published_at(platform, item)
                    message += f"，平台返回发布时间 {published:%Y-%m-%d %H:%M:%S}（北京时间）" if published else "，平台未返回有效发布时间"
                else:
                    city = content_log_title({"title": filters["city"]})
                    message += f"，内容地点及文本未匹配配置地点《{city}》"
                report(
                    db,
                    task,
                    message,
                    "filtered",
                    shard=shard.shard_id,
                )
                return False
        if comment and not await db.scalar(
            select(m.CrawlerTaskContentMap.id).where(
                m.CrawlerTaskContentMap.task_id == task.task_id,
                m.CrawlerTaskContentMap.content_id == str(item.get(content_key)),
            )
        ):
            return False
        if versioned and hit and (known or not at_limit):
            hit.admitted = True
            if not known:
                hit.first_hit = True
        if known:
            if lead_state.refreshing.get():
                return False
            task.duplicate_count += 1
            if not comment:
                run = await db.get(m.CrawlerTaskRun, (task.task_id, task.run_number))
                if run and run.duplicate_count is not None:
                    run.duplicate_count += 1
                count_page("duplicates")
            return False
        if at_limit:
            return False
        if comment and await comment_full(db, task, item.get(content_key)):
            return False
        if not versioned:
            row = await save_unversioned(db, platform, model, key, business_id, item)
        extras = {"content_id": str(item.get(content_key) or ""), "run_number": task.run_number} if comment else {}
        db.add(mapping(
            task_id=task.task_id, platform=platform, shard_id=shard.shard_id, account_id=shard.account_id,
            result_table=model.__tablename__, result_id=str(row.id), **{map_key: business_id}, **extras,
        ))
        if not comment:
            if versioned:
                run = await db.get(m.CrawlerTaskRun, (task.task_id, task.run_number))
                if run and run.new_content_count is not None:
                    run.new_content_count += 1
            task.checkpoint_version += 1
            db.add(m.CrawlerCheckpoint(
                task_id=task.task_id, shard_id=shard.shard_id, scope=scope_key("detail", business_id),
                boundary="detail", version=task.checkpoint_version,
                payload_json=json.dumps({"done": True, "content_id": business_id}),
            ))
        setattr(task, count, getattr(task, count) + 1)
        if comment:
            task.round_comments += 1
            run = await db.get(m.CrawlerTaskRun, (task.task_id, task.run_number))
            if run and run.new_comment_count is not None:
                run.new_comment_count += 1
        shard.last_progress_at = utcnow()
        if not comment:
            count_page("saved")
        return True


async def save_unversioned(db, platform, model, key, business_id, item):
    from config.regions import note_region, public_ip_location

    values = {
        k: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v
        for k, v in item.items() if k in model.__table__.c and k not in ("id", "add_ts") and not k.startswith("bird_")
    }
    values["last_modify_ts"] = int(time.time() * 1000)
    row = await db.scalar(select(model).where(getattr(model, key) == business_id))
    if platform == "xhs":
        values["sub_comment_count"] = int(values.get("sub_comment_count") or 0)
        values["ip_location"] = public_ip_location(item) or None
        if row:
            for field in ("nickname", "ip_location"):
                if not values.get(field):
                    values.pop(field, None)
    previous = {column.key: getattr(row, column.key) for column in model.__table__.columns} if row else None
    values.update(note_region(values, previous))
    if row is None:
        row = model(**values, add_ts=values["last_modify_ts"])
        db.add(row)
    else:
        for name, value in values.items():
            setattr(row, name, value)
    await db.flush()
    return row


async def login_state(verified, *, nickname=None, interactive=False):
    if not active():
        return False
    async with ownership() as (db, task, shard):
        account = await db.get(m.CrawlerAccount, shard.account_id)
        if verified:
            from database.account_names import refresh_name
            if shard.status == "awaiting_login" and task.error_code == "login_expired" and not json.loads(task.risk_event_ids_json):
                task.error_code = task.last_error = shard.last_error = None
            if (interactive or shard.status == "awaiting_login") and task.purpose != "health":
                account.last_login_at = utcnow()
            if isinstance(nickname, str) and nickname.strip() and nickname.strip() != account.nickname:
                account.nickname = nickname.strip()[:255]
                await refresh_name(db, account)
            account.login_required = False
            shard.last_progress_at = utcnow()
            account.login_status, account.needs_attention, account.last_verified_at = (
                "verified",
                False,
                utcnow(),
            )
            account.failure_count, account.last_error = 0, None
            reauth = await db.scalar(select(m.CrawlerCheckpoint).where(
                m.CrawlerCheckpoint.shard_id == shard.shard_id,
                m.CrawlerCheckpoint.scope == scope_key("reauth", ""),
            ))
            if reauth and json.loads(reauth.payload_json).get("requested"):
                reauth.payload_json = json.dumps({
                    "requested": False, "verified_at": utcnow().isoformat() + "Z",
                })
            shard.status = task.status = "running"
            if qr := os.getenv("MEDIACRAWLER_QR_CODE_PATH"):
                Path(qr).unlink(missing_ok=True)
        else:
            if task.purpose == "health":
                raise BoundaryExit("awaiting_login")
            if task.purpose == "crawl" and account.login_status == "verified" and not json.loads(task.risk_event_ids_json):
                from api.services.task_errors import failure_context
                from api.services.task_notice import enqueue

                reauth = await db.scalar(select(m.CrawlerCheckpoint).where(
                    m.CrawlerCheckpoint.shard_id == shard.shard_id,
                    m.CrawlerCheckpoint.scope == scope_key("reauth", "")))
                if not reauth or not json.loads(reauth.payload_json).get("requested"):
                    task.error_code = "login_expired"
                    task.last_error = shard.last_error = failure_context(task, shard, "登录失效，请重新扫码", "login")
                    enqueue(db, task, shard, "login_expired", operation="login")
            account.login_status = shard.status = task.status = "awaiting_login"
        report(
            db,
            task,
            "平台确认登录有效" if verified else "等待平台登录验证",
            "login",
            shard=shard.shard_id,
        )
        return verified and task.purpose in ("login", "health")
