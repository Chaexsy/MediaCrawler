"""Durable SQL work queue shared by API, scheduler, workers and fenced children."""

import asyncio
import hashlib
import json
import os
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from sqlalchemy import delete, func, select, text, URL
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from config.capabilities import PLATFORMS
from config.db_config import mysql_db_config, sqlite_db_config
from database import task_models as m
from database.account_names import account_name
from tools.browser_environment import MANAGED_PLATFORMS, browser_ready
from .secrets import encrypt_secret
from .task_errors import explain_previous_search_failure, failure_context
from . import task_schedule, task_keywords

ACTIVE = ("running", "awaiting_login")
CLAIMABLE = ("queued", "running", "awaiting_login")
RESTING = ("draft", "paused", "stopped", "failed", "interrupted", "completed")
ACTIONS = {
    "start": ("draft",),
    "run": RESTING,
    "resume": ("paused", "interrupted", "stopped", "awaiting_login"),
    "retry": ("failed", "interrupted"),
    "reset": RESTING,
    "pause": (*CLAIMABLE, *RESTING),
    "stop": (*CLAIMABLE, "draft", "paused", "interrupted", "failed", "pausing", "completed"),
}


def uid():
    return str(uuid4())


def utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def request_block(task, *, new_round=False):
    if task.authorization_until and task.authorization_until <= utcnow():
        return "任务授权已到期，请核对授权范围和截止时间"
    if not new_round and task.request_budget is not None and task.requests_used >= task.request_budget:
        return "本轮请求预算已用完，请调整预算后继续或手动启动新一轮"
    return None


def effective_interval(settings):
    # Old tasks had a five-second floor even when the stored value was lower.
    floor = 2 if 'exclude_irrelevant' in settings else 5
    return max(floor, settings.get('request_interval', 5))


def running_block(task, shard):
    now = utcnow()
    if task.authorization_until and task.authorization_until <= now:
        return "任务授权已到期，已暂停并保留断点"
    if shard.status == "running" and shard.last_progress_at:
        interval = json.loads(task.storage_json).get("request_interval", 5)
        if (now - shard.last_progress_at).total_seconds() > max(900, 4 * interval):
            return "分片长时间没有业务进展，已暂停并保留断点"
    return None


def iso(value):
    return (
        value.replace(tzinfo=timezone.utc).isoformat() if isinstance(value, datetime) else value
    )


def public(row, exclude=()):
    return {
        col.key: iso(getattr(row, col.key))
        for col in row.__table__.columns
        if col.key not in exclude
    }


def db_url():
    if url := os.getenv("MEDIACRAWLER_TASK_DB_URL"):
        return url
    if os.getenv("MEDIACRAWLER_TASK_DB_OPTION") in ("mysql", "db"):
        cfg = mysql_db_config
        return URL.create(
            "mysql+asyncmy",
            username=cfg["user"],
            password=cfg["password"],
            host=cfg["host"],
            port=int(cfg["port"]),
            database=cfg["db_name"],
            query={"charset": "utf8mb4"},
        )
    path = os.getenv("MEDIACRAWLER_TASK_SQLITE_PATH", sqlite_db_config["db_path"])
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    return URL.create("sqlite+aiosqlite", database=path)


def report(session, task, message, kind="state", level="info", shard=None, details=None):
    session.add(
        m.CrawlerEvent(
            task_id=task.task_id,
            shard_id=shard,
            event_type=kind,
            payload_json=json.dumps({"message": message, **(details or {})}, ensure_ascii=False),
        )
    )
    session.add(
        m.CrawlerTaskLog(task_id=task.task_id, shard_id=shard, level=level, message=message)
    )


async def finish_round(db, task, *, completed=False):
    if task.started_at and task.platform in MANAGED_PLATFORMS:
        run = await db.get(m.CrawlerTaskRun, (task.task_id, task.run_number))
        if run and run.finished_at is None:
            run.finished_at = task.finished_at or utcnow()
        if run and completed and not run.summary_json:
            from .collection_diagnostics import complete_run
            await complete_run(db, task, run)


def select_rotation(task, shards, *, advance=False):
    settings = json.loads(task.storage_json)
    pairs = settings.get("rotation_pairs")
    if not pairs:
        return
    index = settings.get("rotation_index", 0)
    completed = {s.target for s in shards if s.status == "completed"}
    if advance and completed.issuperset(pairs[index]):
        index = (index + 1) % len(pairs)
        settings["rotation_index"] = index
        task.storage_json = json.dumps(settings, ensure_ascii=False)
    inactive = {target for pair in pairs for target in pair} - set(pairs[index])
    for shard in shards:
        if shard.target in inactive:
            shard.status = "skipped"


def task_view(task, shards):
    fields = ["targets", "filters", "account_ids", "storage", "risk_event_ids"]
    item = public(task, [f + "_json" for f in fields] + ['schedule_times_json', 'pending_keywords_json'])
    item['schedule_times'] = json.loads(task.schedule_times_json or '[]')
    item['schedule_mode'] = 'daily' if item['schedule_times'] else 'interval' if task.schedule_interval_minutes else 'manual'
    item['schedule_enabled'] = task_schedule.armed(task) and (task.schedule_enabled is True or bool(task.next_run_at))
    item['earliest_run_at'] = iso(task_schedule.earliest(task))
    item['pending_keywords'] = json.loads(task.pending_keywords_json) if task.pending_keywords_json else None
    if item['pending_keywords']:
        from config.task_filters import search_queries
        pending = item['pending_keywords']
        pending['queries'] = search_queries(pending['targets'], pending['filters'])
    for key in fields:
        item[key] = json.loads(getattr(task, key + "_json"))
    if task.platform in MANAGED_PLATFORMS:
        settings = item['storage']
        item['effective_request_interval'] = effective_interval(settings)
        settings['request_interval'] = item['effective_request_interval']
        settings.setdefault('exclude_irrelevant', False)
        settings.setdefault('enable_metadata', task.platform == 'xhs')
    item["shards"] = [public(s, {"lease_token"}) for s in shards]
    item["risk_blocked"] = bool(item["risk_event_ids"])
    rotation = {target for pair in item["storage"].get("rotation_pairs", []) for target in pair}
    for shard in item["shards"]:
        # Older workers marked unclaimed shards completed when the task quota was full.
        if shard["status"] == "completed" and shard["attempts"] == 0:
            shard["status"] = "skipped"
        shard["skip_reason"] = None
        if shard["status"] == "skipped":
            shard["skip_reason"] = (
                "rotation" if shard["target"] in rotation else "content_limit"
                if task.total_quota is not None and task.content_count >= task.total_quota
                else "not_executed"
            )
    item["retry_count"] = sum(max(0, s.attempts - 1) for s in shards)
    return item


async def stored_counts(db, items):
    """Retained first-hit results by task and shard, including older configurations."""
    await db.flush()
    ids = [item["task_id"] for item in items]
    if not ids:
        return items
    from .source_control import annotate_tasks
    await annotate_tasks(db, items)
    runs = m.CrawlerTaskRun
    complete = dict((await db.execute(select(runs.task_id, runs.statistics_complete).join(m.CrawlerTask).where(
        runs.task_id.in_(ids), runs.run_number == m.CrawlerTask.run_number))).all())
    for item in items:
        item["statistics_complete"] = complete.get(item["task_id"]) if item["started_at"] else None
    risks = {row.event_id: public(row) for row in await db.scalars(select(m.CrawlerRiskEvent).where(
        m.CrawlerRiskEvent.event_id.in_({key for item in items for key in item.get("risk_event_ids", [])}))) }
    for item in items:
        item["risk_events"] = [risks[key] for key in item.get("risk_event_ids", []) if key in risks]
        await explain_previous_search_failure(db, item)
    reauth_rows = await db.execute(
        select(m.CrawlerCheckpoint.shard_id, m.CrawlerCheckpoint.payload_json).where(
            m.CrawlerCheckpoint.task_id.in_(ids), m.CrawlerCheckpoint.boundary == "reauth"
        )
    )
    reauth = {shard_id: json.loads(payload) for shard_id, payload in reauth_rows}
    for item in items:
        for shard in item["shards"]:
            login = reauth.get(shard["shard_id"], {})
            shard["reauth_requested"] = bool(login.get("requested"))
            shard["reauth_verified_at"] = login.get("verified_at")
    verification_rows = await db.execute(
        select(m.CrawlerCheckpoint.shard_id, m.CrawlerCheckpoint.payload_json).where(
            m.CrawlerCheckpoint.task_id.in_(ids), m.CrawlerCheckpoint.boundary == "verification"
        )
    )
    verification = {sid: json.loads(payload) for sid, payload in verification_rows}
    for item in items:
        for shard in item["shards"]:
            state = verification.get(shard["shard_id"])
            shard["verification"] = dict(state) if state else None
            if state and state.get("phase") in ("ready", "auto_solving", "awaiting_human", "awaiting_access", "checking") and not shard["worker_id"] and shard["status"] not in ("queued", "running"):
                shard["verification"]["phase"] = "closed"
            if state and state.get("phase") in ("closed", "expired"):
                for record in (item, shard):
                    if record.get("last_error") == "等待人工安全验证，请打开验证窗口":
                        record["last_error"] = state.get("message") or "验证会话已结束，任务已保留断点"
    for mapping, field in (
        (m.CrawlerTaskContentMap, "stored_content_count"),
        (m.CrawlerTaskCommentMap, "stored_comment_count"),
    ):
        rows = await db.execute(
            select(mapping.task_id, mapping.shard_id, func.count())
            .where(mapping.task_id.in_(ids))
            .group_by(mapping.task_id, mapping.shard_id)
        )
        totals = defaultdict(int)
        counts = {}
        for task_id, shard_id, count in rows:
            totals[task_id] += count
            counts[task_id, shard_id] = count
        for item in items:
            item[field] = totals[item["task_id"]]
            for shard in item["shards"]:
                shard[field] = counts.get((item["task_id"], shard["shard_id"]), 0)
            item["unassigned_" + field] = item[field] - sum(
                shard[field] for shard in item["shards"]
            )
    return items


async def active_account_sessions(db):
    """A queued login has no assigned shard yet. A timed-out one has no live lease."""
    task, shard = m.CrawlerTask, m.CrawlerTaskShard
    rows = await db.execute(select(task.task_id, task.account_ids_json).join(
        shard, shard.task_id == task.task_id
    ).where(task.purpose.in_(("login", "health")), (task.status == "queued") | shard.lease_token.is_not(None)))
    return {aid: tid for tid, account_ids in rows for aid in json.loads(account_ids)}


class TaskRepository:
    def __init__(self, engine=None):
        self.engine = engine or create_async_engine(
            db_url(), pool_pre_ping=True, hide_parameters=True
        )
        self.sessions = async_sessionmaker(self.engine, expire_on_commit=False)
        self.sqlite = self.engine.dialect.name == "sqlite"
        self._ready = False
        self._init_lock = asyncio.Lock()

    async def ensure_schema(self):
        if self._ready:
            return
        async with self._init_lock:
            if not self._ready:
                async with self.engine.begin() as conn:
                    # Production migrations run in the backup-protected release step.
                    if self.sqlite:
                        from database.migrate import upgrade

                        await conn.run_sync(upgrade)
                    await conn.execute(
                        select(m.RuntimeHeartbeat.instance).where(
                            m.RuntimeHeartbeat.instance == "queue"
                        )
                    )
                self._ready = True

    @asynccontextmanager
    async def write(self):
        await self.ensure_schema()
        async with self.sessions() as session, session.begin():
            # This short lock covers allocation, state changes and result admission only. Network I/O is outside it.
            if self.sqlite:
                await session.execute(text("BEGIN IMMEDIATE"))
            else:
                await session.execute(
                    select(m.RuntimeHeartbeat.instance)
                    .where(m.RuntimeHeartbeat.instance == "queue")
                    .with_for_update()
                )
            yield session

    async def close(self):
        await self.engine.dispose()

    async def update_policy(self, task_id, request):
        patch = request.model_dump(exclude_unset=True, exclude={'expected_fingerprint'})
        async with self.write() as db:
            task = await db.get(m.CrawlerTask, task_id)
            if not task:
                raise KeyError(task_id)
            shards = await self.shards(db, task_id)
            if (task.platform not in MANAGED_PLATFORMS or task.purpose != 'crawl' or task.status not in RESTING
                    or any(s.lease_token for s in shards) or await db.get(m.CrawlerArtifactCleanup, task_id)):
                raise ValueError('请在采集任务可编辑且分片退出后修改采集策略')
            if task.config_fingerprint != request.expected_fingerprint:
                raise ValueError('任务配置已被修改，请重新打开编辑')
            if not patch or (patch.get('enable_metadata') and task.platform != 'xhs'):
                raise ValueError('请提交当前平台支持的采集策略')
            settings = json.loads(task.storage_json)
            settings['request_interval'] = effective_interval(settings)
            settings.setdefault('exclude_irrelevant', False)
            settings.setdefault('enable_metadata', task.platform == 'xhs')
            settings.update(patch)
            task.storage_json = json.dumps(settings, ensure_ascii=False)
            task.config_fingerprint = hashlib.sha256((task.config_fingerprint + task.storage_json).encode()).hexdigest()
            report(db, task, '采集策略已保存，下一次领取分片时生效', 'policy', details=patch)
            return (await stored_counts(db, [task_view(task, shards)]))[0]

    async def create(
        self,
        values,
        *,
        legacy=False,
        purpose="crawl",
        cookie=None,
        queue=False,
        update_task_id=None,
        expected_fingerprint=None,
    ):
        cfg = dict(values)
        if cfg["platform"] in ("xhs", "dy", "wb"):
            cfg["headless"] = False
        targets = list(dict.fromkeys(cfg["targets"]))
        platform, ids = cfg["platform"], list(dict.fromkeys(cfg.get("account_ids", [])))
        async with self.write() as db:
            from . import douyin_pc
            if douyin_pc.managed(platform):
                if cfg.get('proxy_pool_id'):
                    raise ValueError(douyin_pc.MESSAGES['conflict'])
                if cookie or cfg['login_type'] != 'qrcode':
                    raise ValueError('抖音专用 Worker 只支持本地扫码登录')
                if queue and (reason := await douyin_pc.blocked(db)):
                    raise ValueError(reason)
            previous_task = None
            if update_task_id:
                previous_task = await db.get(m.CrawlerTask, update_task_id)
                if not previous_task:
                    raise KeyError(update_task_id)
                if (
                    previous_task.purpose != "crawl"
                    or previous_task.status not in RESTING
                    or any(s.lease_token for s in await self.shards(db, update_task_id))
                ):
                    raise ValueError("请先暂停或停止任务，等待全部分片退出后编辑")
                if previous_task.config_fingerprint != expected_fingerprint:
                    raise ValueError("任务配置已被修改，请重新打开编辑")
                if previous_task.platform != platform:
                    raise ValueError("编辑任务时需沿用原平台")
                if previous_task.run_number and not json.loads(previous_task.account_ids_json) and ids:
                    raise ValueError("请先在任务管理中选择账号，再编辑配置，以保留原任务的采集进度")
                if not ids:
                    ids = json.loads(previous_task.account_ids_json)
                    cfg["account_ids"] = ids
                if await db.get(m.CrawlerArtifactCleanup, update_task_id):
                    raise ValueError("任务附件正在清理，请稍后编辑")
                if (
                    (
                        cfg["content_limit"] is not None
                        and cfg["content_limit"] < previous_task.content_count
                    )
                    or (
                        cfg["comment_limit"] is not None
                        and cfg["comment_limit"] < previous_task.comment_count
                    )
                ):
                    raise ValueError("任务配额应大于或等于已采集数量")
            if cfg["login_type"] == "cookie" and not ids and not cookie:
                raise ValueError("Cookie 登录需要选择已配置账号")
            if legacy and await db.scalar(
                select(m.CrawlerTask.task_id)
                .where(
                    m.CrawlerTask.legacy.is_(True),
                    m.CrawlerTask.status.in_((*CLAIMABLE, "pausing", "stopping")),
                )
                .limit(1)
            ):
                raise ValueError("已有旧版接口任务在运行")
            for aid in ids:
                account = await db.get(m.CrawlerAccount, aid)
                if not account or account.platform != platform or account.deleted_at or account.cleanup_action:
                    raise ValueError("所选账号不存在或平台不匹配")
                if queue and account.risk_state != "clear":
                    raise ValueError("账号存在未处理风险，请先在账号中心核对")
            if queue and purpose in ("login", "health") and set(ids).intersection(await active_account_sessions(db)):
                raise ValueError("账号已有登录或健康检查进行中，请查看当前验证")
            if pid := cfg.get("proxy_pool_id"):
                pool = await db.get(m.CrawlerProxyPool, pid)
                if not pool or not pool.enabled:
                    raise ValueError("代理池不可用")
            if platform in PLATFORMS and not ids and queue:
                raise ValueError("请先在账号中心添加账号并选择采集账号")
            if platform not in PLATFORMS and legacy and not ids and not cookie:
                previous = await db.scalar(
                    select(m.CrawlerAccount)
                    .where(
                        m.CrawlerAccount.platform == platform,
                        m.CrawlerAccount.legacy_default.is_(True),
                        m.CrawlerAccount.deleted_at.is_(None),
                        m.CrawlerAccount.cleanup_action.is_(None),
                        m.CrawlerAccount.login_required.is_(False),
                        m.CrawlerAccount.login_type == cfg["login_type"],
                    )
                    .limit(1)
                )
                if previous:
                    if queue and previous.risk_state != "clear":
                        raise ValueError("默认账号存在未处理风险，请先在账号中心核对")
                    ids = [previous.account_id]
            if platform not in PLATFORMS and not ids:
                # Preserve the CLI-only legacy platforms outside the workbench.
                name = await self.account_alias(db, platform)
                account = self.new_account(name, platform, cfg["login_type"], cookie)
                account.legacy_default = legacy and not cookie
                db.add(account)
                ids = [account.account_id]
            start_page = cfg["start_page"]
            authorization_until = cfg.get("authorization_until")
            if authorization_until:
                authorization_until = datetime.fromisoformat(authorization_until).astimezone(timezone.utc).replace(tzinfo=None)
                if queue and authorization_until <= utcnow():
                    raise ValueError("任务授权已到期，请核对授权范围和截止时间")
            budget = cfg.get("request_budget") if platform in MANAGED_PLATFORMS else None
            if previous_task:
                # Older API clients may edit a task without knowing these fields.
                if 'schedule_interval_minutes' not in cfg and not cfg.get('schedule_mode'):
                    cfg['schedule_interval_minutes'] = previous_task.schedule_interval_minutes
                    cfg['schedule_times'] = json.loads(previous_task.schedule_times_json or '[]')
                    cfg['min_interval_minutes'] = previous_task.min_interval_minutes
                if "authorization_until" not in cfg:
                    authorization_until = previous_task.authorization_until
                if "request_budget" not in cfg:
                    budget = previous_task.request_budget
            if platform in MANAGED_PLATFORMS:
                cfg["request_budget"] = budget
                cfg["authorization_until"] = iso(authorization_until)
            previous_settings = json.loads(previous_task.storage_json) if previous_task else {}
            cfg.setdefault('request_interval', effective_interval(previous_settings))
            storage = {key: cfg[key] for key in (
                "enable_comments", "enable_sub_comments", "enable_media", "headless", "request_interval", "start_page",
            )}
            from config.task_filters import search_queries
            queries = search_queries(targets, cfg["filters"])
            if platform in MANAGED_PLATFORMS:
                storage['exclude_irrelevant'] = cfg.setdefault('exclude_irrelevant', previous_settings.get('exclude_irrelevant', False))
                storage['enable_metadata'] = platform == 'xhs' and cfg.get('enable_metadata', previous_settings.get('enable_metadata', True))
                cfg['enable_metadata'] = storage['enable_metadata']
                storage.update(task_keywords.rotations(cfg, previous_settings, queries))
                for key in ("comment_per_post", "comment_per_round", "savings_mode", "refresh_budget"):
                    value = cfg.get(key, previous_settings.get(key))
                    if value is not None:
                        storage[key] = value
                        cfg[key] = value
            configuration = dict(
                name=cfg["name"],
                platform=platform,
                login_type=cfg["login_type"],
                crawler_type=cfg["crawler_type"],
                targets_json=json.dumps(targets, ensure_ascii=False),
                account_ids_json=json.dumps(ids),
                filters_json=json.dumps(cfg["filters"]),
                proxy_pool_id=cfg.get("proxy_pool_id"),
                total_quota=cfg["content_limit"],
                total_comment_quota=cfg["comment_limit"],
                request_budget=budget,
                authorization_until=authorization_until,
                recovery_policy=cfg["recovery_policy"],
                schedule_interval_minutes=cfg.get("schedule_interval_minutes"),
                schedule_times_json=json.dumps(cfg['schedule_times']) if cfg.get('schedule_times') else None,
                min_interval_minutes=cfg.get('min_interval_minutes'),
                schedule_enabled=False if cfg.get('schedule_mode') else None,
                save_option=cfg["save_option"],
                storage_json=json.dumps(storage),
                current_page=start_page,
                status="queued" if queue else "draft",
                config_fingerprint=hashlib.sha256(
                    json.dumps(cfg, sort_keys=True).encode()
                ).hexdigest(),
            )
            if previous_task:
                task = previous_task
                in_place = True
                stage_search = platform in MANAGED_PLATFORMS and task.crawler_type == cfg['crawler_type'] == 'search' and bool(task.started_at)
                for key, value in configuration.items():
                    if key in ('total_quota', 'total_comment_quota', 'current_page', 'status', 'config_fingerprint',
                               'request_budget', 'authorization_until', 'schedule_interval_minutes', 'schedule_times_json',
                               'min_interval_minutes', 'schedule_enabled', 'name') or (stage_search and key == 'targets_json'):
                        continue
                    previous_value = getattr(task, key)
                    if key.endswith("_json"):
                        previous_value, value = json.loads(previous_value), json.loads(value)
                    if key == "storage_json":
                        ignored = ['comment_per_post', 'comment_per_round', 'savings_mode', 'refresh_budget',
                                   'request_interval', 'exclude_irrelevant', 'enable_metadata']
                        if stage_search:
                            ignored.extend(['rotation_pairs', 'rotation_index'])
                        for field in ignored:
                            previous_value.pop(field, None)
                            value.pop(field, None)
                    if stage_search and key == 'filters_json':
                        for field in task_keywords.KEYS:
                            previous_value.pop(field, None)
                            value.pop(field, None)
                    if previous_value != value:
                        in_place = False
                        break
                if in_place:
                    changes = []
                    if any(previous_settings.get(key) != storage.get(key) for key in
                           ('request_interval', 'exclude_irrelevant', 'enable_metadata')):
                        changes.append('请求间隔与采集策略已保存，下一次领取分片时生效')
                    task.name = configuration['name']
                    if task_schedule.update(task, configuration, explicit=bool(cfg.get('schedule_mode'))):
                        changes.append('运行计划已保存')
                    if stage_search:
                        if task_keywords.stage(task, configuration, explicit=cfg.get('rotation_groups') is not None):
                            changes.append('关键词将在下一轮生效' if task.pending_keywords_json else '已撤销下一轮关键词修改')
                        # Keep the live rotation cursor until the pending revision takes effect.
                        for field in ('rotation_pairs', 'rotation_index'):
                            storage.pop(field, None)
                            if field in previous_settings:
                                storage[field] = previous_settings[field]
                        configuration['storage_json'] = json.dumps(storage)
                    return await self.update_content_limit(db, task, configuration, changes)
                if stage_search and (task.pending_keywords_json or (cfg.get('rotation_groups') is not None and
                        task_keywords.keywords(configuration) != task_keywords.keywords(vars(task)))):
                    raise ValueError('请分开修改关键词与需要重建分片的其他设置，以保留本轮进度')
                if await db.scalar(select(m.CrawlerMediaJob.result_id).where(m.CrawlerMediaJob.task_id == task.task_id).limit(1)):
                    raise ValueError("请先继续任务完成待处理图片，再修改分片配置")
                await finish_round(db, task)
                for model in (m.CrawlerCheckpoint, m.CrawlerProxyLease, m.CrawlerTaskShard):
                    await db.execute(delete(model).where(model.task_id == task.task_id))
                for key, value in configuration.items():
                    setattr(task, key, value)
                task.control_requested = ""
                task.requests_used = task.round_comments = task.refresh_used = 0
                task.error_code = None
                task.current_offset = task.checkpoint_version = 0
                task.started_at = task.finished_at = task.last_error = task.current_target = (
                    None
                )
                task.schedule_planned_at = task.next_run_at = task.pending_keywords_json = None
                task.current_cursor = task.current_since_id = task.current_search_id = None
                task.current_account_id = task.current_proxy_lease_id = (
                    task.current_worker_id
                ) = task.heartbeat_at = None
            else:
                task = m.CrawlerTask(
                    task_id=uid(), purpose=purpose, legacy=legacy, **configuration
                )
            return await self.save_task(db, task, queries, updated=bool(previous_task))

    async def save_task(self, db, task, queries, *, updated=False):
        """Persist the task and its initial shards under the caller's queue lock."""
        db.add(task)
        await db.flush()
        queued = task.status == "queued"
        if queued:
            from .source_control import task_block
            if reason := await task_block(db, task):
                raise ValueError(reason)
        shards = [
            m.CrawlerTaskShard(
                shard_id=uid(),
                task_id=task.task_id,
                target=t,
                target_index=i,
                status=task.status,
                current_page=task.current_page,
            )
            for i, t in enumerate(queries)
        ]
        select_rotation(task, shards)
        db.add_all(shards)
        report(
            db,
            task,
            (
                "配置已更新，保留已采集数据，从起始页重新执行"
                if updated
                else "任务已入队" if queued else "草稿已保存"
            ),
        )
        await db.flush()
        return (await stored_counts(db, [task_view(task, shards)]))[0]

    async def update_content_limit(self, db, task, configuration, changes):
        """Keep result attribution and make quota-truncated tasks manually resumable."""
        limit = configuration["total_quota"]
        reached = task.total_quota is not None and task.content_count >= task.total_quota
        extended = reached and (limit is None or limit > task.total_quota)
        task.total_quota = limit
        task.total_comment_quota = configuration["total_comment_quota"]
        task.storage_json = configuration["storage_json"]
        policy_changed = (task.request_budget, task.authorization_until) != (
            configuration["request_budget"], configuration["authorization_until"]
        )
        task.request_budget = configuration["request_budget"]
        task.authorization_until = configuration["authorization_until"]
        task.config_fingerprint = configuration["config_fingerprint"]
        shards = await self.shards(db, task.task_id)
        message = '，'.join(changes) if changes else "内容上限已更新为" + ("不限" if limit is None else str(limit))
        if policy_changed:
            message += "，请求预算和授权设置已更新，本轮已使用次数保留"
        if extended:
            # Older checkpoints do not distinguish exhausted pages from quota truncation.
            # Replay pagination while keeping detail/comment checkpoints and first-hit maps.
            await db.execute(
                delete(m.CrawlerCheckpoint).where(
                    m.CrawlerCheckpoint.task_id == task.task_id,
                    m.CrawlerCheckpoint.boundary.in_(("search", "creator", "target")),
                )
            )
            task.status, task.control_requested = "paused", ""
            task.finished_at, task.last_error, task.current_target = utcnow(), None, None
            task.current_page = configuration["current_page"]
            task.current_offset = 0
            task.current_cursor = task.current_since_id = task.current_search_id = None
            for shard in shards:
                shard.status, shard.current_page = "paused", task.current_page
                shard.current_offset = 0
                shard.current_cursor = shard.current_since_id = shard.current_search_id = None
                shard.last_error = shard.next_run_at = None
            select_rotation(task, shards)
            message += "，任务已暂停待继续；继续后从起始页重查，已采集内容按 ID 去重，分片归属保留"
        report(db, task, message)
        return (await stored_counts(db, [task_view(task, shards)]))[0]

    @staticmethod
    async def account_alias(db, platform, requested=None, *, exclude_id=None):
        # Call under write() so concurrent creates and renames see the last committed alias.
        query = select(m.CrawlerAccount.name).where(m.CrawlerAccount.platform == platform)
        if exclude_id is not None:
            query = query.where(m.CrawlerAccount.account_id != exclude_id)
        return account_name(platform, await db.scalars(query), requested)

    @staticmethod
    def new_account(name, platform, login_type, cookie=None):
        aid = uid()
        root = Path(
            os.getenv("MEDIACRAWLER_ACCOUNT_PROFILE_ROOT", "browser_data/accounts")
        ).absolute()
        return m.CrawlerAccount(
            account_id=aid,
            name=name,
            platform=platform,
            login_type=login_type,
            profile_path=str(root / platform / aid),
            encrypted_cookies=encrypt_secret(cookie),
        )

    async def shards(self, db, tid):
        return (
            await db.scalars(
                select(m.CrawlerTaskShard)
                .where(m.CrawlerTaskShard.task_id == tid, m.CrawlerTaskShard.status != 'retired')
                .order_by(m.CrawlerTaskShard.target_index)
            )
        ).all()

    async def list_tasks(self, *, status=None, platform=None, keyword=None, purpose=None, limit=50, offset=0):
        await self.ensure_schema()
        query = select(m.CrawlerTask)
        if status:
            query = query.where(m.CrawlerTask.status == status)
        else:
            query = query.where(m.CrawlerTask.status != "archived")
        if platform:
            query = query.where(m.CrawlerTask.platform == platform)
        if purpose:
            query = query.where(m.CrawlerTask.purpose == purpose)
        if keyword:
            query = query.where(m.CrawlerTask.name.contains(keyword, autoescape=True))
        async with self.sessions() as db:
            total = await db.scalar(select(func.count()).select_from(query.subquery()))
            tasks = (
                await db.scalars(
                    query.order_by(m.CrawlerTask.created_at.desc()).limit(limit).offset(offset)
                )
            ).all()
            shards = (
                await db.scalars(
                    select(m.CrawlerTaskShard)
                    .where(m.CrawlerTaskShard.task_id.in_([t.task_id for t in tasks]), m.CrawlerTaskShard.status != 'retired')
                    .order_by(m.CrawlerTaskShard.target_index)
                )
            ).all()
            return (
                await stored_counts(
                    db,
                    [
                        task_view(t, [s for s in shards if s.task_id == t.task_id])
                        for t in tasks
                    ],
                ),
                total,
            )

    async def latest_legacy(self):
        await self.ensure_schema()
        async with self.sessions() as db:
            task = await db.scalar(
                select(m.CrawlerTask)
                .where(m.CrawlerTask.legacy.is_(True))
                .order_by(m.CrawlerTask.created_at.desc(), m.CrawlerTask.task_id.desc())
                .limit(1)
            )
            return (
                (
                    await stored_counts(
                        db, [task_view(task, await self.shards(db, task.task_id))]
                    )
                )[0]
                if task
                else None
            )

    async def get_task(self, tid):
        await self.ensure_schema()
        async with self.sessions() as db:
            task = await db.get(m.CrawlerTask, tid)
            return (
                (await stored_counts(db, [task_view(task, await self.shards(db, tid))]))[0]
                if task
                else None
            )

    async def set_schedule(self, tid, request):
        from . import douyin_pc
        from .source_control import task_block
        async with self.write() as db:
            task = await db.get(m.CrawlerTask, tid)
            if not task:
                raise KeyError(tid)
            if task.purpose != 'crawl' or task.status == 'archived' or not (task.schedule_times_json or task.schedule_interval_minutes):
                raise ValueError('请先在采集任务中配置运行计划')
            if task.config_fingerprint != request.expected_fingerprint:
                raise ValueError('任务配置已变化，请刷新后重试')
            shards = await self.shards(db, tid)
            if request.enabled:
                if task.status in ('failed', 'interrupted', 'pausing', 'stopping', 'awaiting_login') or json.loads(task.risk_event_ids_json):
                    raise ValueError('请先处理当前任务，再启用定时')
                if task.total_quota is not None and task.content_count >= task.total_quota:
                    raise ValueError('任务已达内容上限')
                if reason := request_block(task, new_round=True) or await task_block(db, task):
                    raise ValueError(reason)
                if douyin_pc.managed(task.platform) and (reason := await douyin_pc.blocked(db, task.proxy_pool_id)):
                    raise ValueError(reason)
                if task.status in ('paused', 'stopped') and not any(s.lease_token for s in shards):
                    if not task.started_at or all(s.status in ('completed', 'skipped') for s in shards):
                        task.status = 'completed' if task.started_at else 'draft'
                        task.control_requested = ''
                task.schedule_enabled = True
                if not task.next_run_at and task.status in ('draft', 'completed', 'running'):
                    task_schedule.plan(task, utcnow(), running=task.status == 'running')
                message = '定时计划已启用' if task.status not in ('paused', 'stopped') else '本轮等待手动继续，完成后恢复定时'
            else:
                task.schedule_enabled = False
                task.schedule_planned_at = task.next_run_at = None
                message = '定时计划已挂起'
            report(db, task, message, 'schedule')
            await db.flush()
            return (await stored_counts(db, [task_view(task, shards)]))[0]

    async def action(self, tid, action, *, worker_assignment=None):
        async with self.write() as db:
            if worker_assignment:
                worker_id, shard_id, attempt = worker_assignment
                await self.require_online_worker(db, worker_id)
                shard = await db.get(m.CrawlerTaskShard, shard_id)
                if (
                    not shard
                    or shard.task_id != tid
                    or shard.worker_id != worker_id
                    or not shard.lease_token
                    or shard.attempts != attempt
                    or not shard.heartbeat_at
                    or shard.heartbeat_at < utcnow() - timedelta(seconds=25)
                ):
                    raise ValueError("Worker 当前分片已变化，请刷新后重试")
            task = await db.get(m.CrawlerTask, tid)
            if not task:
                raise KeyError(tid)
            if action in ("start", "resume", "retry", "reset", "run") and await db.get(
                m.CrawlerArtifactCleanup, tid
            ):
                raise ValueError("任务附件正在清理，请稍后重试")
            shards = await self.shards(db, tid)
            new_round = action == "run" or (
                action == "resume" and task.purpose == "crawl"
                and all(s.status in ("completed", "skipped") for s in shards)
            )
            if action in ("start", "resume", "retry", "run"):
                earliest = task_schedule.earliest(task)
                if (new_round or action == 'start') and earliest and earliest > utcnow():
                    raise ValueError(f'未达到最小运行间隔，最早可于 {earliest + timedelta(hours=8):%Y-%m-%d %H:%M:%S}（北京时间）运行')
                from . import douyin_pc
                if douyin_pc.managed(task.platform) and (reason := await douyin_pc.blocked(db, task.proxy_pool_id)):
                    raise ValueError(reason)
                if reason := request_block(task, new_round=new_round):
                    raise ValueError(reason)
            if action in ("start", "resume", "retry", "reset", "run"):
                accounts = await db.scalars(select(m.CrawlerAccount).where(m.CrawlerAccount.account_id.in_(json.loads(task.account_ids_json))))
                if json.loads(task.risk_event_ids_json) or any(a.risk_state != "clear" for a in accounts):
                    raise ValueError("任务存在未处理的账号风险，请先在账号中心登记处理结果")
                if action != "reset":
                    from .source_control import task_block
                    if reason := await task_block(db, task):
                        raise ValueError(reason)
                    task.error_code = None
            if (
                action == "stop"
                and (task.status in ("stopped", "stopping") or (task.status == "completed" and task.next_run_at is None))
                or action == "pause"
                and task.status in ("paused", "pausing")
            ):
                return (await stored_counts(db, [task_view(task, shards)]))[0]
            if task.status not in ACTIONS[action] or (
                action in ("reset", "retry", "resume", "run") and any(s.lease_token for s in shards)
            ):
                raise ValueError(f"当前状态 {task.status} 无法执行 {action}")
            if action == "reset":
                await self.reset_progress(db, task, shards)
                db.add(m.CrawlerArtifactCleanup(task_id=tid, cleanup_id=uid()))
            elif new_round:
                if task.purpose != "crawl":
                    raise ValueError("新一轮运行仅适用于采集任务")
                await self.queue_new_run(db, task, shards)
            elif action in ("pause", "stop"):
                task.schedule_planned_at = task.next_run_at = None
                task.control_requested = action
                resting, pending = (
                    ("paused", "pausing") if action == "pause" else ("stopped", "stopping")
                )
                for s in shards:
                    if not s.lease_token and s.status not in ("completed", "skipped"):
                        s.status = resting
                task.status = pending if any(s.lease_token for s in shards) else resting
                if task.status == resting:
                    task.finished_at = utcnow()
                    if resting == "stopped":
                        await finish_round(db, task)
            else:
                if any(s.lease_token for s in shards):
                    raise ValueError("分片仍在退出")
                if not task.started_at:
                    task.next_run_at = task.schedule_planned_at = None
                task.status, task.control_requested, task.last_error, task.finished_at = (
                    "queued",
                    "",
                    None,
                    None,
                )
                for s in shards:
                    if s.status not in ("completed", "skipped"):
                        s.status, s.last_error, s.next_run_at = "queued", None, None
            report(db, task, f"{action} → {task.status}")
            await db.flush()
            return (await stored_counts(db, [task_view(task, shards)]))[0]

    async def queue_new_run(self, db, task, shards):
        """Restart pagination while retaining first-hit maps and saved detail markers."""
        await finish_round(db, task)
        select_rotation(task, shards, advance=task.started_at is not None)
        await task_keywords.apply_pending(db, task, shards)
        await db.execute(delete(m.CrawlerCheckpoint).where(
            m.CrawlerCheckpoint.task_id == task.task_id,
            m.CrawlerCheckpoint.boundary.not_in(("detail", "account_switch")),
        ))
        task.status, task.control_requested = "queued", ""
        task.requests_used = task.round_comments = task.refresh_used = 0
        task.error_code = None
        task.started_at = task.finished_at = task.next_run_at = task.schedule_planned_at = task.last_error = None
        task.current_target = task.current_worker_id = task.current_proxy_lease_id = None
        task.current_account_id = task.heartbeat_at = None
        task.current_page = json.loads(task.storage_json)["start_page"]
        task.current_offset = 0
        task.current_cursor = task.current_since_id = task.current_search_id = None
        task.checkpoint_version += 1
        for shard in shards:
            shard.status, shard.current_page = "queued", task.current_page
            shard.account_id = shard.last_progress_at = None
            shard.current_offset = shard.attempts = 0
            shard.current_cursor = shard.current_since_id = shard.current_search_id = None
            shard.last_error = shard.next_run_at = None
        select_rotation(task, shards)
        report(db, task, "新一轮采集已入队，领取后按实际启动时间计算范围，已采集内容按 ID 去重", "run")

    async def enqueue_scheduled(self):
        """The queue lock fences multiple schedulers and manual task operations."""
        from .source_control import pause_task, task_block
        queued = []
        async with self.write() as db:
            due = (await db.scalars(select(m.CrawlerTask).where(
                m.CrawlerTask.purpose == "crawl",
                m.CrawlerTask.status.in_(['completed', 'draft']),
                m.CrawlerTask.control_requested == "",
                (m.CrawlerTask.schedule_interval_minutes.is_not(None) | m.CrawlerTask.schedule_times_json.is_not(None)),
                (m.CrawlerTask.schedule_enabled.is_(True) | m.CrawlerTask.schedule_enabled.is_(None)),
                m.CrawlerTask.next_run_at <= utcnow(),
            ))).all()
            for task in due:
                earliest = task_schedule.earliest(task)
                if earliest and earliest > utcnow():
                    task.next_run_at = earliest
                    continue
                if json.loads(task.risk_event_ids_json):
                    continue
                if reason := request_block(task, new_round=True) or await task_block(db, task):
                    await pause_task(self, db, task, reason)
                    continue
                shards = await self.shards(db, task.task_id)
                if any(shard.lease_token for shard in shards) or await db.get(m.CrawlerArtifactCleanup, task.task_id):
                    continue
                from . import douyin_pc
                if douyin_pc.managed(task.platform) and (reason := await douyin_pc.blocked(db, task.proxy_pool_id)):
                    await douyin_pc.pause(self, db, task, shards[0], reason)
                    continue
                if task.total_quota is not None and task.content_count >= task.total_quota:
                    task.next_run_at = None
                    report(db, task, "任务已达到累计内容上限，定时运行已挂起，可提高上限后启动新一轮", "schedule")
                    continue
                await self.queue_new_run(db, task, shards)
                queued.append(task.task_id)
        return queued

    async def reauthenticate(self, tid, shard_id, *, manual=False):
        """Queue an explicit QR login on the original shard without losing its progress."""
        from database.task_mapping import scope_key

        async with self.write() as db:
            task = await db.get(m.CrawlerTask, tid)
            shard = await db.get(m.CrawlerTaskShard, shard_id)
            if not task or not shard or shard.task_id != tid:
                raise KeyError(tid)
            if task.purpose != "crawl" or task.platform not in MANAGED_PLATFORMS:
                raise ValueError("此任务不支持浏览器验证")
            from . import douyin_pc
            if douyin_pc.managed(task.platform) and (reason := await douyin_pc.blocked(db, task.proxy_pool_id)):
                raise ValueError(reason)
            if not manual and task.platform != "xhs":
                raise ValueError("任务内扫码重登仅支持小红书采集任务")
            if shard.status in ("completed", "skipped", "retired"):
                raise ValueError("该分片已经结束，请核对未完成分片")
            if shard.account_id not in json.loads(task.account_ids_json):
                raise ValueError("分片原账号已不在任务配置中，请重新核对账号")
            if await db.get(m.CrawlerArtifactCleanup, tid):
                raise ValueError("任务附件正在清理，请稍后重试")
            shards = await self.shards(db, tid)
            stage = "verification" if manual else "reauth"
            marker = await db.scalar(select(m.CrawlerCheckpoint).where(
                m.CrawlerCheckpoint.shard_id == shard_id,
                m.CrawlerCheckpoint.scope == scope_key(stage, ""),
            ))
            pending = marker and json.loads(marker.payload_json).get("requested")
            if pending and task.status in CLAIMABLE and (
                shard.lease_token or shard.status == "queued"
            ):
                return (await stored_counts(db, [task_view(task, shards)]))[0]
            if reason := request_block(task):
                raise ValueError(reason)
            if json.loads(task.risk_event_ids_json):
                raise ValueError("验证会话已结束，请先在账号中心登记风险处理结果")
            from .source_control import task_block
            if reason := await task_block(db, task):
                raise ValueError(reason)
            allowed = ("failed", "paused", "interrupted", "awaiting_login") if manual else ("awaiting_login",)
            if task.status not in allowed or any(s.lease_token for s in shards):
                raise ValueError("请等待当前分片退出后重新登录")
            account = await db.get(m.CrawlerAccount, shard.account_id) if shard.account_id else None
            if not account or (not manual and account.login_type != "qrcode"):
                raise ValueError("请在账号中心配置扫码登录后重试")
            if account.risk_state != "clear" or (account.cooldown_until and account.cooldown_until > utcnow()):
                raise ValueError("请先核对账号风险和限制期限")
            if await db.scalar(select(m.CrawlerTaskShard.shard_id).where(
                m.CrawlerTaskShard.account_id == account.account_id,
                m.CrawlerTaskShard.lease_token.is_not(None),
            ).limit(1)):
                raise ValueError("该账号正在其他任务中使用，请等待释放")
            if not marker:
                marker = m.CrawlerCheckpoint(
                    task_id=tid, shard_id=shard_id,
                    scope=scope_key(stage, ""), boundary=stage,
                )
                db.add(marker)
            task.checkpoint_version += 1
            marker.version = task.checkpoint_version
            old_state = json.loads(marker.payload_json or "{}")
            if old_state.get("phase") == "verified":
                old_state = {}
            old_state.pop("risk_event_id", None)
            marker.payload_json = json.dumps(
                {**old_state, "requested": True, "phase": "queued", "session_id": uid(), "message": None,
                 "deadline": None, "human_takeover": True, "auto_exhausted": True}
                if manual else {"requested": True}
            )
            task.status, task.control_requested, task.last_error = "queued", "", None
            task.finished_at = None
            for item in shards:
                if item.status not in ("completed", "skipped"):
                    item.status, item.last_error, item.next_run_at = "queued", None, None
            message = (
                "正在打开原任务账号的浏览器，完成人工安全验证后可继续采集"
                if manual else "正在准备当前任务的登录二维码，扫码确认后自动继续采集"
            )
            report(db, task, message, "verification" if manual else "login", shard=shard_id)
            return (await stored_counts(db, [task_view(task, shards)]))[0]

    async def cancel_pending_verification(self, tid, shard_id, session_id):
        from database.task_mapping import scope_key

        async with self.write() as db:
            task = await db.get(m.CrawlerTask, tid)
            shard = await db.get(m.CrawlerTaskShard, shard_id)
            if not task or not shard or shard.task_id != tid:
                raise KeyError(tid)
            marker = await db.scalar(select(m.CrawlerCheckpoint).where(
                m.CrawlerCheckpoint.shard_id == shard_id,
                m.CrawlerCheckpoint.scope == scope_key("verification", ""),
            ))
            state = json.loads(marker.payload_json) if marker else {}
            if state.get("session_id") != str(session_id) or state.get("phase") != "queued" or task.control_requested:
                raise ValueError("验证会话状态已变化，请稍后再关闭窗口")
            state.update(phase="closed", requested=False)
            marker.payload_json = json.dumps(state)
            task.control_requested = "pause"
            shards = await self.shards(db, tid)
            for item in shards:
                if not item.lease_token and item.status not in ("completed", "skipped"):
                    item.status = "paused"
            await self.aggregate(db, task)
            report(db, task, "人工验证准备已取消，任务已暂停并保留断点", "verification", shard=shard_id)
            return (await stored_counts(db, [task_view(task, shards)]))[0]

    async def reset_progress(self, db, task, shards):
        tid = task.task_id
        await finish_round(db, task)
        for model in (m.CrawlerCheckpoint, m.CrawlerTaskContentMap, m.CrawlerTaskCommentMap, m.CrawlerQueryHit, m.CrawlerMediaJob):
            await db.execute(delete(model).where(model.task_id == tid))
        task.status, task.control_requested = "draft", ""
        task.content_count = task.comment_count = task.duplicate_count = task.failure_count = (
            task.checkpoint_version
        ) = 0
        task.started_at = task.finished_at = task.last_error = task.current_target = None
        task.next_run_at = task.schedule_planned_at = None
        if task.schedule_enabled:
            task.schedule_enabled = False
        task.pending_keywords_json = None
        task.run_number = 0
        task.requests_used = task.round_comments = task.refresh_used = 0
        task.error_code = task.last_page_at = None
        task.current_account_id = task.current_proxy_lease_id = task.current_worker_id = (
            task.heartbeat_at
        ) = None
        task.current_offset = 0
        task.current_cursor = task.current_since_id = task.current_search_id = None
        task.current_page = json.loads(task.storage_json)["start_page"]
        for s in shards:
            s.status, s.current_page, s.attempts, s.current_offset = (
                "draft",
                task.current_page,
                0,
                0,
            )
            s.current_cursor = s.current_search_id = s.current_since_id = s.last_error = (
                s.next_run_at
            ) = s.account_id = s.last_progress_at = None
        select_rotation(task, shards)

    async def claim_shard(self, worker_id):
        from . import douyin_pc
        from .source_control import exhausted, members, pause_task, task_block
        async with self.write() as db:
            worker = await db.get(m.RuntimeHeartbeat, worker_id)
            if worker and (worker.role != "worker" or not worker.accepting_tasks):
                return None
            environment = json.loads(worker.environment_json) if worker and worker.environment_json else None
            ready = browser_ready(environment)
            active = (
                await db.scalars(
                    select(m.CrawlerTaskShard).where(
                        m.CrawlerTaskShard.lease_token.is_not(None)
                    )
                )
            ).all()
            slots = 1 if self.sqlite else 2
            if len(active) >= slots or any(s.worker_id == worker_id for s in active):
                return None
            busy = {s.account_id for s in active}
            running_tasks = {s.task_id for s in active}
            for aid in list(busy):
                if aid and (account := await db.get(m.CrawlerAccount, aid)) and account.source_id:
                    busy.update(await members(db, account))
            rows = (
                await db.execute(
                    select(m.CrawlerTask, m.CrawlerTaskShard)
                    .join(m.CrawlerTaskShard)
                    .where(
                        m.CrawlerTask.status.in_(CLAIMABLE),
                        m.CrawlerTask.control_requested == "",
                        m.CrawlerTaskShard.status == "queued",
                        (m.CrawlerTaskShard.next_run_at.is_(None))
                        | (m.CrawlerTaskShard.next_run_at <= utcnow()),
                    )
                    .order_by(m.CrawlerTask.created_at, m.CrawlerTaskShard.target_index)
                )
            ).all()
            verification_rows = await db.execute(select(
                m.CrawlerCheckpoint.task_id, m.CrawlerCheckpoint.shard_id, m.CrawlerCheckpoint.payload_json
            ).where(
                m.CrawlerCheckpoint.boundary == "verification",
                m.CrawlerCheckpoint.task_id.in_({task.task_id for task, _ in rows}),
            ))
            pending_verification = defaultdict(set)
            for tid, sid, payload in verification_rows:
                if json.loads(payload).get("requested"):
                    pending_verification[tid].add(sid)
            checked_sources = set()
            priority = {}
            pc_busy = None
            for task, shard in rows:
                if task.control_requested or json.loads(task.risk_event_ids_json):
                    continue
                if douyin_pc.managed(task.platform):
                    if pc_busy is None:
                        pc_busy = await douyin_pc.in_use(db, active)
                    if pc_busy:
                        continue
                    if reason := await douyin_pc.blocked(db, task.proxy_pool_id):
                        await douyin_pc.pause(self, db, task, shard, reason)
                        continue
                if task.task_id not in priority:
                    settings = json.loads(task.storage_json)
                    pairs = settings.get("rotation_pairs")
                    priority[task.task_id] = set()
                    if pairs:
                        active_pair = pairs[settings["rotation_index"]]
                        priority[task.task_id] = {s.target for s in await self.shards(db, task.task_id)
                                                  if s.target in active_pair and s.status not in ("completed", "skipped")}
                if priority[task.task_id] and shard.target not in priority[task.task_id]:
                    continue
                if task.task_id not in checked_sources:
                    checked_sources.add(task.task_id)
                    # A sibling can still be committing the last admitted response.
                    if reason := await task_block(db, task, check_budget=task.task_id not in running_tasks):
                        await pause_task(self, db, task, reason)
                        continue
                if task.platform in MANAGED_PLATFORMS:
                    if task.task_id in running_tasks and task.request_budget is not None and task.requests_used >= task.request_budget:
                        continue
                    if not ready and not douyin_pc.managed(task.platform):
                        continue
                    wait = await db.get(m.CrawlerServiceWait, task.platform)
                    if wait and wait.retry_at > utcnow():
                        shard.next_run_at = wait.retry_at
                        continue
                if reason := request_block(task):
                    expired = task.authorization_until and task.authorization_until <= utcnow()
                    await pause_task(self, db, task, reason, code="authorization" if expired else "task_budget")
                    continue
                verifying = pending_verification.get(task.task_id, set())
                if verifying and shard.shard_id not in verifying:
                    continue
                if (
                    task.purpose == "crawl"
                    and not shard.attempts
                    and task.total_quota
                    and task.content_count >= task.total_quota
                ):
                    shard.status = "skipped"
                    report(
                        db,
                        task,
                        f"分片 {shard.target_index + 1} 未执行，任务已达到内容上限 {task.total_quota}",
                        "skipped",
                        shard=shard.shard_id,
                    )
                    await self.aggregate(db, task)
                    continue
                ids = json.loads(task.account_ids_json)
                from database.task_mapping import scope_key

                reauth = await db.scalar(select(m.CrawlerCheckpoint).where(
                    m.CrawlerCheckpoint.shard_id == shard.shard_id,
                    m.CrawlerCheckpoint.scope == scope_key("reauth", ""),
                ))
                reauth_requested = bool(reauth and json.loads(reauth.payload_json).get("requested")) or shard.shard_id in verifying
                if not ids or (reauth_requested and shard.account_id not in ids):
                    task.control_requested, task.next_run_at = "pause", None
                    task.last_error = "分片账号不在任务配置中，请重新核对账号"
                    shard.status = "paused"
                    await self.aggregate(db, task)
                    report(db, task, task.last_error, "account_mismatch", "warning", shard.shard_id)
                    continue
                start = shard.target_index % len(ids)
                ordered = (
                    [shard.account_id] if reauth_requested
                    else list(dict.fromkeys([shard.account_id, *ids[start:], *ids[:start]]))
                )
                for aid in ordered:
                    if aid not in ids or aid in busy:
                        continue
                    acc = await db.get(m.CrawlerAccount, aid)
                    if not acc or acc.platform != task.platform or acc.risk_state != "clear" or acc.deleted_at or acc.cleanup_action:
                        continue
                    if task.task_id in running_tasks and acc.source_id:
                        source = await db.get(m.CrawlerSource, acc.source_id)
                        if exhausted(source, utcnow()) or exhausted(acc, utcnow()):
                            busy.add(aid)
                            continue
                    if acc.cooldown_until and acc.cooldown_until > utcnow():
                        continue
                    if not acc.needs_attention or task.purpose != "crawl" or reauth_requested:
                        break
                else:
                    cooling = await db.scalar(select(m.CrawlerAccount.account_id).where(
                        m.CrawlerAccount.account_id.in_(ids), m.CrawlerAccount.cooldown_until > utcnow()
                    ).limit(1))
                    if not busy.intersection(ids) and not cooling:
                        shard.status, task.last_error = "awaiting_login", "所选账号需要人工验证"
                        await self.aggregate(db, task)
                    continue
                token = uid()
                shard.status, shard.worker_id, shard.account_id, shard.lease_token = (
                    "running",
                    worker_id,
                    aid,
                    token,
                )
                shard.attempts += 1
                shard.last_progress_at = shard.heartbeat_at = task.heartbeat_at = utcnow()
                shard.next_run_at = None
                if task.started_at is None:
                    task.started_at = utcnow()
                    if task.run_number == 0 and task.platform in MANAGED_PLATFORMS:
                        # Resetting results keeps charged requests. Never reuse a billed round number.
                        task.run_number = await db.scalar(select(func.max(m.CrawlerTaskRun.run_number)).where(
                            m.CrawlerTaskRun.task_id == task.task_id)) or 0
                    task.run_number += 1
                    if task.platform in MANAGED_PLATFORMS:
                        db.add(m.CrawlerTaskRun(task_id=task.task_id, run_number=task.run_number,
                            started_at=task.started_at, new_content_count=0, statistics_complete=True,
                            new_comment_count=0, duplicate_count=0, incidents_json='{}', intake_json='{}',
                            query_snapshot_json=task_keywords.snapshot(await self.shards(db, task.task_id), json.loads(task.filters_json))))
                    from config.task_filters import LOCAL_TIME
                    from media_platform.xhs.search_filters import native_time_filter

                    filters = json.loads(task.filters_json)
                    if period := filters.get("published_within"):
                        anchor = task.started_at.replace(tzinfo=timezone.utc).astimezone(LOCAL_TIME)
                        lower = anchor - timedelta(days=int(period))
                        message = f"第 {task.run_number} 轮发布时间范围 {lower:%Y-%m-%d %H:%M:%S} 至 {anchor:%Y-%m-%d %H:%M:%S}（北京时间）"
                        if task.platform == "xhs" and task.crawler_type == "search":
                            native = native_time_filter(filters, task.started_at)
                            message += f"，小红书原生时间筛选 {native or '不限'}"
                        report(db, task, message, "time_window")
                elif task.platform in MANAGED_PLATFORMS:
                    run = await db.get(m.CrawlerTaskRun, (task.task_id, task.run_number))
                    if run:
                        run.finished_at = None
                if task_schedule.armed(task) and not task.next_run_at and not task.schedule_planned_at:
                    task_schedule.plan(task, utcnow(), running=True)
                task.status, task.current_worker_id, task.current_account_id = (
                    "running",
                    worker_id,
                    aid,
                )
                task.current_target, task.current_page = shard.target, shard.current_page
                report(
                    db,
                    task,
                    f"Worker 已领取分片 {shard.target_index + 1}，起始页 {shard.current_page}",
                    "claim",
                    shard=shard.shard_id,
                    details={"account_id": aid, "worker_id": worker_id, "run_number": task.run_number,
                             "config_fingerprint": task.config_fingerprint, "environment": environment or {}},
                )
                await db.flush()
                return {**public(shard), "platform": task.platform, "purpose": task.purpose}
        return None

    async def aggregate(self, db, task):
        previous = task.status
        shards = await self.shards(db, task.task_id)
        states = {s.status for s in shards}
        live = [s for s in shards if s.lease_token]
        if task.control_requested:
            final = {
                "stop": "stopped",
                "pause": "paused",
                "fail": "failed",
                "login": "awaiting_login",
                "interrupt": "interrupted",
            }[task.control_requested]
            task.status = (
                {"stopped": "stopping", "paused": "pausing"}.get(final, final)
                if live
                else final
            )
        elif "running" in states:
            task.status = "running"
        elif "awaiting_login" in states:
            task.status = "awaiting_login"
        elif "queued" in states:
            task.status = "queued"
        elif "failed" in states:
            task.status = "failed"
        else:
            task.status = "completed"
        if live:
            current = next((s for s in live if s.status == "running"), live[0])
            task.current_target, task.current_page = current.target, current.current_page
            task.current_account_id, task.current_worker_id = (
                current.account_id,
                current.worker_id,
            )
            task.heartbeat_at, task.current_proxy_lease_id = (
                current.heartbeat_at,
                current.proxy_lease_id,
            )
        else:
            task.heartbeat_at = task.current_worker_id = task.current_proxy_lease_id = None
            if task.status == "completed":
                task.last_error = task.error_code = None
            if task.status != "queued" and (task.status != previous or not task.finished_at):
                task.finished_at = utcnow()
            completed = task.status == 'completed' and previous != 'completed'
            if completed and task.started_at:
                task_schedule.after_completion(task, task.finished_at)
            elif task.status in ('paused', 'stopped') or (
                task.schedule_times_json and task.status in ('failed', 'interrupted', 'awaiting_login')
            ):
                task.schedule_planned_at = task.next_run_at = None
            if task.status in ("completed", "stopped", "failed"):
                await finish_round(db, task, completed=completed)

    async def finish(self, token, outcome, message=None, *, error_code=None, operation=None):
        async with self.write() as db:
            shard = await db.scalar(
                select(m.CrawlerTaskShard).where(m.CrawlerTaskShard.lease_token == token)
            )
            if not shard:
                return
            task = await db.get(m.CrawlerTask, shard.task_id)
            if error_code and not task.control_requested and not json.loads(task.risk_event_ids_json):
                task.error_code = error_code
            await self.release(db, task, shard, outcome, message, operation=operation)
            await self.aggregate(db, task)

    async def release(self, db, task, shard, outcome, message, *, operation=None):
        acc = await db.get(m.CrawlerAccount, shard.account_id)
        lease = (
            await db.get(m.CrawlerProxyLease, shard.proxy_lease_id)
            if shard.proxy_lease_id
            else None
        )
        if lease:
            lease.released_at = utcnow()
            if outcome == "proxy_error":
                from .proxy_service import mark_health

                await mark_health(
                    db, await db.get(m.CrawlerProxyEndpoint, lease.endpoint_id), False, None
                )
        original_outcome = outcome
        independent = not task.control_requested and not json.loads(task.risk_event_ids_json)
        marker = await db.scalar(select(m.CrawlerCheckpoint).where(
            m.CrawlerCheckpoint.shard_id == shard.shard_id,
            m.CrawlerCheckpoint.boundary == "verification",
        ))
        verification = json.loads(marker.payload_json) if marker else {}
        from . import douyin_pc
        if outcome == 'interrupted' and douyin_pc.managed(task.platform) and not task.control_requested:
            outcome, task.error_code = 'paused', 'douyin_pc'
            message = douyin_pc.MESSAGES['offline']
        if outcome == "interrupted" and verification.get("requested"):
            # A lost browser cannot be reattached or silently restarted by auto recovery.
            outcome = "paused"
        if outcome == "risk_wait":
            # A sibling can finish or yield while another shard owns the verification window.
            outcome = "queued"
        if json.loads(task.risk_event_ids_json) and not (
            acc and acc.risk_state == "clear" and original_outcome in ("risk_wait", "completed")
        ):
            outcome = "paused"
        worker_paused = outcome == "paused" and not task.control_requested
        if worker_paused:
            task.control_requested = "pause"
            task.next_run_at = None
        if task.control_requested:
            if outcome != "completed" and not worker_paused:
                message = None
            outcome = {
                "stop": "stopped",
                "pause": "paused",
                "fail": "failed",
                "login": "awaiting_login",
                "interrupt": "interrupted",
            }[task.control_requested]
        elif outcome == "cooling_down" and acc:
            outcome, task.control_requested = "paused", "pause"
        elif outcome == "service_wait":
            wait = await db.get(m.CrawlerServiceWait, task.platform)
            outcome = "queued" if wait else "failed"
            shard.next_run_at = wait.retry_at if wait else None
        elif outcome == "account_unavailable" and acc:
            acc.needs_attention, acc.last_error = True, message
            acc.failure_count += 1
            spare = await db.scalar(
                select(m.CrawlerAccount.account_id)
                .where(
                    m.CrawlerAccount.account_id.in_(json.loads(task.account_ids_json)),
                    m.CrawlerAccount.account_id != acc.account_id,
                    m.CrawlerAccount.needs_attention.is_(False),
                )
                .limit(1)
            )
            outcome = "queued" if spare else "failed"
        elif outcome in ("proxy_error", "proxy_expired") and shard.attempts < 5:
            outcome = "queued"
            shard.next_run_at = utcnow() + timedelta(seconds=5)
        elif outcome in ("proxy_error", "proxy_expired"):
            outcome = "failed"
        elif outcome == "interrupted" and task.recovery_policy == "auto":
            outcome = "queued"
        if (
            outcome in ("failed", "awaiting_login", "interrupted")
            and not task.control_requested
        ):
            task.control_requested = {
                "failed": "fail",
                "awaiting_login": "login",
                "interrupted": "interrupt",
            }[outcome]
        if original_outcome == "awaiting_login" and acc and message:
            acc.login_status, acc.needs_attention, acc.last_error = "expired", True, message
            if acc.login_required and not acc.last_login_at:
                acc.login_status = "unknown"
            acc.failure_count += 1
        elif task.purpose == "login" and acc and acc.login_status == "awaiting_login":
            # A cancelled or interrupted login has no live QR code after the lease is released.
            acc.login_status = "unknown"
        if outcome in ("paused", "stopped", "failed", "interrupted", "completed", "awaiting_login"):
            if outcome == "completed" and verification.get("phase") == "queued":
                ended = "分片已完成，无需打开验证窗口"
                verification.update(phase="closed", requested=False, message=ended)
                marker.payload_json = json.dumps(verification, ensure_ascii=False)
                report(db, task, ended, "verification", shard=shard.shard_id)
            elif verification.get("phase") in ("queued", "ready", "auto_solving", "awaiting_human", "awaiting_access", "checking"):
                ended = "任务已暂停，验证会话已结束" if outcome == "paused" else "任务已退出，验证会话已结束"
                verification.update(phase="closed", requested=False, message=message or ended)
                marker.payload_json = json.dumps(verification, ensure_ascii=False)
                message = message or ended
        if independent and task.purpose == "crawl" and outcome in ("failed", "awaiting_login", "interrupted", "paused"):
            from .task_notice import enqueue

            code = task.error_code or ("login_expired" if outcome == "awaiting_login" else "worker")
            if code == "business_response" and not operation:
                operation = task.crawler_type
            if outcome == "interrupted" and not message:
                message = "采集进程中断，已保留最后成功断点"
            if (outcome != "paused" or task.error_code) and not (
                    outcome == "awaiting_login" and shard.status == "awaiting_login" and shard.last_error):
                enqueue(db, task, shard, code, operation=operation, detail=message)
            if message and code != "verification":
                message = failure_context(task, shard, message, operation)
        if message:
            task.last_error = shard.last_error = message
        if independent and outcome in ('failed', 'interrupted', 'paused', 'awaiting_login') and (
                task.error_code != 'verification' and (message or task.error_code)):
            from .collection_diagnostics import record_incident
            await record_incident(db, task, 'error', f'{shard.shard_id}:{shard.attempts}',
                                  message or task.error_code)
        if outcome in ("failed", "awaiting_login") and message:
            task.failure_count += 1
        (
            shard.status,
            shard.lease_token,
            shard.worker_id,
            shard.heartbeat_at,
            shard.proxy_lease_id,
        ) = (
            outcome,
            None,
            None,
            None,
            None,
        )
        report(
            db,
            task,
            message or f"分片 {shard.target_index + 1} → {outcome}",
            outcome,
            "warning" if message else "info",
            shard.shard_id,
        )

    async def register_worker(self, instance, hostname, process_id, environment=None):
        async with self.write() as db:
            beat = await db.get(m.RuntimeHeartbeat, instance)
            if not beat:
                beat = m.RuntimeHeartbeat(instance=instance, role="worker")
                db.add(beat)
            beat.started_at = beat.seen_at = utcnow()
            beat.hostname, beat.process_id = hostname, process_id
            if environment is not None:
                beat.environment_json = json.dumps(environment)

    async def require_online_worker(self, db, instance):
        beat = await db.get(m.RuntimeHeartbeat, instance)
        if not beat or beat.role != "worker":
            raise KeyError(instance)
        if beat.seen_at < utcnow() - timedelta(seconds=25):
            raise ValueError("Worker 已离线，请等待实例恢复后操作")
        return beat

    async def update_worker_environment(self, instance, environment):
        async with self.write() as db:
            beat = await db.get(m.RuntimeHeartbeat, instance)
            beat.environment_json = json.dumps(environment)
            beat.seen_at = utcnow()

    async def set_worker_accepting(self, instance, accepting):
        async with self.write() as db:
            beat = await self.require_online_worker(db, instance)
            beat.accepting_tasks = accepting
        return await self.get_worker(instance)

    async def list_workers(self, include_offline=False, instance=None):
        await self.ensure_schema()
        now = utcnow()
        async with self.sessions() as db:
            # One joined snapshot keeps assignment details consistent while workers finish.
            stmt = (
                select(
                    m.RuntimeHeartbeat, m.CrawlerTaskShard, m.CrawlerTask, m.CrawlerAccount.name
                )
                .outerjoin(
                    m.CrawlerTaskShard,
                    (m.CrawlerTaskShard.worker_id == m.RuntimeHeartbeat.instance)
                    & m.CrawlerTaskShard.lease_token.is_not(None),
                )
                .outerjoin(m.CrawlerTask, m.CrawlerTask.task_id == m.CrawlerTaskShard.task_id)
                .outerjoin(
                    m.CrawlerAccount,
                    m.CrawlerAccount.account_id == m.CrawlerTaskShard.account_id,
                )
                .where(m.RuntimeHeartbeat.role == "worker")
                .order_by(
                    (m.RuntimeHeartbeat.seen_at >= now - timedelta(seconds=25)).desc(),
                    m.RuntimeHeartbeat.instance,
                )
                .limit(100)
            )
            if instance:
                stmt = stmt.where(m.RuntimeHeartbeat.instance == instance)
            elif not include_offline:
                stmt = stmt.where(m.RuntimeHeartbeat.seen_at >= now - timedelta(seconds=25))
            result = []
            for beat, shard, task, account_name in (await db.execute(stmt)).all():
                online = beat.seen_at >= now - timedelta(seconds=25)
                assignment = None
                if shard and task:
                    marker = await db.scalar(select(m.CrawlerCheckpoint).where(
                        m.CrawlerCheckpoint.shard_id == shard.shard_id,
                        m.CrawlerCheckpoint.boundary == "verification",
                    ))
                    verification = json.loads(marker.payload_json) if marker else {}
                    assignment = {
                        "task_id": task.task_id,
                        "task_name": task.name,
                        "task_status": task.status,
                        "risk_blocked": bool(json.loads(task.risk_event_ids_json)),
                        "last_error": task.last_error,
                        "verification_phase": verification.get("phase"),
                        "platform": task.platform,
                        "shard_id": shard.shard_id,
                        "target": shard.target,
                        "shard_index": shard.target_index + 1,
                        "shard_status": shard.status,
                        "current_page": shard.current_page,
                        "attempt": shard.attempts,
                        "heartbeat_at": iso(shard.heartbeat_at),
                        "account_name": account_name,
                        "content_count": task.content_count,
                        "comment_count": task.comment_count,
                    }
                result.append(
                    {
                        "instance": beat.instance,
                        "online": online,
                        "accepting_tasks": beat.accepting_tasks,
                        "browser_ready": browser_ready(json.loads(beat.environment_json) if beat.environment_json else None),
                        "seen_at": iso(beat.seen_at),
                        "started_at": iso(beat.started_at),
                        "hostname": beat.hostname,
                        "process_id": beat.process_id,
                        "assignment": assignment,
                    }
                )
            return result

    async def get_worker(self, instance):
        rows = await self.list_workers(instance=instance)
        if not rows:
            raise KeyError(instance)
        return rows[0]

    async def tick(self, instance, role, token=None):
        async with self.write() as db:
            beat = await db.get(m.RuntimeHeartbeat, instance)
            if beat:
                beat.seen_at = utcnow()
            else:
                db.add(m.RuntimeHeartbeat(instance=instance, role=role, seen_at=utcnow()))
            if token:
                shard = await db.scalar(
                    select(m.CrawlerTaskShard).where(m.CrawlerTaskShard.lease_token == token)
                )
                if not shard:
                    return "lost"
                task = await db.get(m.CrawlerTask, shard.task_id)
                task.heartbeat_at = shard.heartbeat_at = utcnow()
                if not task.control_requested and task.platform in PLATFORMS:
                    from .source_control import task_block
                    from . import douyin_pc
                    if douyin_pc.managed(task.platform):
                        device = await douyin_pc.status(db)
                        if device['state'] in ('offline', 'browser', 'proxy', 'stopped', 'stopping'):
                            await douyin_pc.pause(self, db, task, shard, device['error'])
                            return 'pause'
                    if reason := running_block(task, shard) or await task_block(
                            db, task, account_ids=[shard.account_id], check_budget=False, check_risk=False):
                        task.last_error = reason
                        task.error_code = "progress_timeout" if "进展" in reason else "authorization"
                        if task.error_code == "progress_timeout":
                            from .task_notice import enqueue

                            task.last_error = shard.last_error = failure_context(task, shard, reason)
                            enqueue(db, task, shard, task.error_code)
                        task.control_requested, task.next_run_at = "pause", None
                        from .collection_diagnostics import record_incident
                        await record_incident(db, task, 'error', f'{shard.shard_id}:{shard.attempts}', task.last_error)
                        report(db, task, task.last_error, "request_block", "warning", shard.shard_id)
                        await self.aggregate(db, task)
                        return "pause"
                if shard.proxy_lease_id:
                    lease = await db.get(m.CrawlerProxyLease, shard.proxy_lease_id)
                    endpoint = await db.get(m.CrawlerProxyEndpoint, lease.endpoint_id)
                    if (
                        lease.expires_at <= utcnow()
                        or not endpoint.enabled
                        or endpoint.last_check_ok is False
                    ):
                        return "proxy_expired"
                return task.control_requested

    async def runtime_health(self):
        await self.ensure_schema()
        async with self.sessions() as db:
            rows = await db.scalars(select(m.RuntimeHeartbeat).where(
                m.RuntimeHeartbeat.role.in_(["scheduler", "worker"]),
                m.RuntimeHeartbeat.seen_at >= utcnow() - timedelta(seconds=25),
            ))
            counts = defaultdict(int)
            for row in rows:
                counts[row.role] += 1
                if row.role == "worker" and row.accepting_tasks and row.environment_json:
                    if browser_ready(json.loads(row.environment_json)):
                        counts["browser_ready"] += 1
            return dict(counts)

    async def reap_expired(self, timeout=30):
        async with self.write() as db:
            expired = (
                await db.scalars(
                    select(m.CrawlerTaskShard).where(
                        m.CrawlerTaskShard.lease_token.is_not(None),
                        m.CrawlerTaskShard.heartbeat_at < utcnow() - timedelta(seconds=timeout),
                    )
                )
            ).all()
            for shard in expired:
                task = await db.get(m.CrawlerTask, shard.task_id)
                report(
                    db,
                    task,
                    "Worker 心跳过期，分片已中断",
                    "interrupted",
                    "warning",
                    shard.shard_id,
                )
                await self.release(db, task, shard, "interrupted", "Worker 心跳过期")
                await self.aggregate(db, task)
            return len(expired)

    async def logs(self, tid, limit=500, after_id=None):
        await self.ensure_schema()
        async with self.sessions() as db:
            query = select(m.CrawlerTaskLog).where(m.CrawlerTaskLog.task_id == tid)
            order = m.CrawlerTaskLog.id
            if after_id is None:
                order = order.desc()
            else:
                query = query.where(m.CrawlerTaskLog.id > after_id)
            rows = (await db.scalars(query.order_by(order).limit(limit))).all()
            return [public(r) for r in (reversed(rows) if after_id is None else rows)]


_repo = None


def get_task_repository():
    global _repo
    if _repo is None:
        _repo = TaskRepository()
    return _repo
