"""Lease-aware checkpoint and storage hooks. CLI crawls have no lease and skip these hooks."""

import hashlib
import json
import os
import time
from contextvars import ContextVar
from contextlib import asynccontextmanager
from pathlib import Path

from sqlalchemy import select
from database import models as r, task_models as m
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


def active():
    return bool(os.environ.get("MEDIACRAWLER_LEASE"))


@asynccontextmanager
async def ownership():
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
        if task.control_requested:
            raise BoundaryExit("controlled")
        yield db, task, shard


async def boundary():
    if active():
        async with ownership():
            pass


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
        row.version, row.payload_json = task.checkpoint_version, json.dumps(state)
        task.current_target = shard.target
        for key in ("page", "offset", "cursor", "since_id", "search_id"):
            if key in state:
                setattr(task, "current_" + key, state[key])
                if stage in ("search", "creator"):
                    setattr(shard, "current_" + key, state[key])
        if stage in ("search", "creator"):
            metrics = state.get("metrics")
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


async def full(kind):
    if not active():
        return False
    async with ownership() as (_, task, __):
        limit = task.total_quota if kind == "content" else task.total_comment_quota
        count = task.content_count if kind == "content" else task.comment_count
        return limit is not None and count >= limit


async def admitted(content_id):
    if not active():
        return True
    async with ownership() as (db, task, _):
        return bool(
            await db.scalar(
                select(m.CrawlerTaskContentMap.id).where(
                    m.CrawlerTaskContentMap.task_id == task.task_id,
                    m.CrawlerTaskContentMap.content_id == str(content_id),
                )
            )
        )


async def record_duplicate():
    async with ownership() as (_, task, __):
        task.duplicate_count += 1
        count_page("duplicates")


async def save(platform, item, comment=False):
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
    async with ownership() as (db, task, shard):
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
        map_key = "comment_id" if comment else "content_id"
        if await db.scalar(
            select(mapping.id).where(
                mapping.task_id == task.task_id, getattr(mapping, map_key) == business_id
            )
        ):
            task.duplicate_count += 1
            if not comment:
                count_page("duplicates")
            return False
        count = "comment_count" if comment else "content_count"
        limit = task.total_comment_quota if comment else task.total_quota
        if limit is not None and getattr(task, count) >= limit:
            return False
        values = {
            k: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v
            for k, v in item.items()
            if k in model.__table__.c and k not in ("id", "add_ts")
        }
        values["last_modify_ts"] = int(time.time() * 1000)
        if platform == "xhs" and comment:
            values["sub_comment_count"] = int(values.get("sub_comment_count") or 0)
        row = await db.scalar(select(model).where(getattr(model, key) == business_id))
        from config.regions import note_region, public_ip_location

        if platform == "xhs":
            values["ip_location"] = public_ip_location(item) or None

        previous = (
            {column.key: getattr(row, column.key) for column in model.__table__.columns}
            if row else None
        )
        values.update(note_region(values, previous))
        if row is None:
            row = model(**values, add_ts=values["last_modify_ts"])
            db.add(row)
        else:
            if platform == "xhs":
                if (
                    not comment
                    and values.get("location")
                    and values["location"] != row.location
                ):
                    row.app_location_label = None
                # A later detail response can omit fields present in an earlier capture.
                for field in ("nickname", "location", "source_keyword", "ip_location"):
                    if not values.get(field):
                        values.pop(field, None)
            for name, value in values.items():
                setattr(row, name, value)
        await db.flush()
        extras = {"content_id": str(item.get(content_key) or "")} if comment else {}
        db.add(
            mapping(
                task_id=task.task_id,
                platform=platform,
                shard_id=shard.shard_id,
                account_id=shard.account_id,
                result_table=model.__tablename__,
                result_id=str(row.id),
                **{map_key: business_id},
                **extras,
            )
        )
        if not comment:
            # A detail and its durable completion marker must commit together.
            task.checkpoint_version += 1
            db.add(
                m.CrawlerCheckpoint(
                    task_id=task.task_id,
                    shard_id=shard.shard_id,
                    scope=scope_key("detail", business_id),
                    boundary="detail",
                    version=task.checkpoint_version,
                    payload_json=json.dumps({"done": True, "content_id": business_id}),
                )
            )
        setattr(task, count, getattr(task, count) + 1)
        if not comment:
            count_page("saved")
        return True


async def login_state(verified):
    if not active():
        return False
    async with ownership() as (db, task, shard):
        account = await db.get(m.CrawlerAccount, shard.account_id)
        if verified:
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
            account.login_status = shard.status = task.status = "awaiting_login"
        report(
            db,
            task,
            "平台确认登录有效" if verified else "等待平台登录验证",
            "login",
            shard=shard.shard_id,
        )
        return verified and task.purpose in ("login", "health")
