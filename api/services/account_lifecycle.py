"""Account inventory and durable, worker-owned local session cleanup."""
import asyncio
import hashlib
import json
import os
import shutil
from collections import defaultdict
from datetime import timedelta
from pathlib import Path
from uuid import UUID

from sqlalchemy import delete, select

from database import task_models as m
from . import source_control
from .task_profile import ProfileBusy, locked_profile
from .task_store import CLAIMABLE, active_account_sessions, public, report, uid, utcnow


def account_view(account, source):
    available = source_control.available_operations(account, source)
    return {
        **public(account, {"encrypted_cookies", "operations_json", "cleanup_qr_json", "cleanup_id", "cleanup_until"}),
        "available_operations": available,
        "metadata_misses": source.metadata_misses if source else 0,
        "metadata_paused": bool(source and source.metadata_misses >= source_control.METADATA_MISS_LIMIT),
        "metadata_shared": bool(source and not source.is_personal),
        "operations": [op for op in available if source_control.permits(account, op)],
    }


async def reset_metadata(repo, account_id):
    async with repo.write() as db:
        account = await db.get(m.CrawlerAccount, account_id)
        if not account or account.deleted_at:
            raise KeyError(account_id)
        source = await db.get(m.CrawlerSource, account.source_id) if account.source_id else None
        if not source or account.platform != 'xhs' or source.platform != 'xhs' or account.cleanup_action:
            raise ValueError('当前账号无法复核地点补查')
        if source.metadata_misses >= source_control.METADATA_MISS_LIMIT:
            source.metadata_misses = 0
        return account_view(account, source)


async def inventory(repo, platform, deleted):
    async with repo.sessions() as db:
        model = m.CrawlerAccount
        query = select(model, m.CrawlerSource).outerjoin(
            m.CrawlerSource, model.source_id == m.CrawlerSource.source_id
        ).where(model.login_status != "purged", model.deleted_at.is_not(None) if deleted else model.deleted_at.is_(None))
        if platform:
            query = query.where(model.platform == platform)
        rows = (await db.execute(query.order_by(model.platform, model.name, model.account_id))).all()
        if not rows or deleted:
            return [account_view(account, source) for account, source in rows]
        bound = defaultdict(list)
        task = m.CrawlerTask
        for item in await db.execute(select(task.task_id, task.name, task.status, task.account_ids_json,
                                            task.next_run_at).where(task.purpose == "crawl", task.status != "archived")
                                      .order_by(task.name, task.task_id)):
            for aid in json.loads(item.account_ids_json):
                bound[aid].append(dict(task_id=item.task_id, name=item.name, status=item.status,
                                       scheduled=item.next_run_at is not None))
        busy = set(await db.scalars(select(m.CrawlerTaskShard.account_id).where(m.CrawlerTaskShard.lease_token.is_not(None))))
        if busy:
            groups = select(model.source_id).where(model.account_id.in_(busy))
            busy.update(await db.scalars(select(model.account_id).where(model.source_id.in_(groups))))
        sessions = await active_account_sessions(db)
        return [{**account_view(account, source), "busy": account.account_id in busy,
                 "active_session_id": sessions.get(account.account_id), "bound_tasks": bound[account.account_id]}
                for account, source in rows]


async def bound_tasks(db, account):
    tasks = await db.scalars(select(m.CrawlerTask).where(m.CrawlerTask.platform == account.platform))
    return [task for task in tasks if account.account_id in json.loads(task.account_ids_json)]


async def request_cleanup(repo, account_id, action):
    async with repo.write() as db:
        account = await db.get(m.CrawlerAccount, account_id)
        if not account:
            raise KeyError(account_id)
        if account.deleted_at:
            if action == "delete":
                return {"status": "deleted"}
            raise ValueError("账号已在回收站")
        if account.cleanup_action:
            if account.cleanup_action != action:
                raise ValueError("账号正在清理，请稍后重试")
            account.cleanup_error = None
            return {"status": "pending"}
        if action == "delete" and account.login_status == "verified":
            raise ValueError("请先登出账号")
        if action == "logout" and account.login_status == "logged_out" and account_id not in await active_account_sessions(db):
            return {"status": "logged_out"}
        account.cleanup_action, account.cleanup_id = action, uid()
        account.login_required = True
        account.encrypted_cookies = None
        tokens = await db.scalars(select(m.CrawlerTaskShard.lease_token).where(
            m.CrawlerTaskShard.account_id == account_id, m.CrawlerTaskShard.lease_token.is_not(None)))
        account.cleanup_qr_json = json.dumps(list(tokens))
        for task in await bound_tasks(db, account):
            if task.status == "archived":
                continue
            if task.status in CLAIMABLE or task.next_run_at or task.status in ("pausing", "stopping"):
                task.control_requested, task.next_run_at = "pause", None
                for shard in await repo.shards(db, task.task_id):
                    if not shard.lease_token and shard.status not in ("completed", "skipped"):
                        shard.status = "paused"
                await repo.aggregate(db, task)
                report(db, task, "账号退出，任务已请求暂停", "account_logout")
        return {"status": "pending"}


async def detach(db, task, aid):
    ids = [key for key in json.loads(task.account_ids_json) if key != aid]
    task.account_ids_json = json.dumps(ids)
    task.config_fingerprint = hashlib.sha256((task.config_fingerprint + ":detach:" + aid).encode()).hexdigest()
    task.checkpoint_version += 1
    if task.current_account_id == aid:
        task.current_account_id = None
    if task.status == "archived":
        return
    if task.purpose != "crawl":
        task.name = "已结束的账号验证"
        task.status, task.control_requested = "archived", "stop"
        return
    task.status, task.control_requested, task.next_run_at = "paused", "pause", None
    task.schedule_planned_at = None
    if not ids and not json.loads(task.risk_event_ids_json):
        task.error_code, task.last_error = "account_missing", "待选账号"
    report(db, task, "已解除账号绑定，任务保持暂停", "account_detached")


async def close_sessions(db, account):
    aid = account.account_id
    shards = list(await db.scalars(select(m.CrawlerTaskShard).where(m.CrawlerTaskShard.account_id == aid)))
    await db.execute(delete(m.CrawlerCheckpoint).where(
        m.CrawlerCheckpoint.shard_id.in_([s.shard_id for s in shards]),
        m.CrawlerCheckpoint.boundary.in_(["verification", "reauth"])))
    account.encrypted_cookies = None
    account.login_type, account.login_status, account.needs_attention = "qrcode", "logged_out", True
    account.last_error = account.last_verified_at = None
    if account.cleanup_action == "delete":
        for task in await bound_tasks(db, account):
            await detach(db, task, aid)
        for shard in shards:
            if shard.status not in ("completed", "skipped"):
                shard.account_id = None
        account.deleted_at = utcnow()
        account.last_login_at = account.last_business_at = None
        account.legacy_default = False
    account.cleanup_action = account.cleanup_id = account.cleanup_until = account.cleanup_qr_json = None


def isolate_profile(account):
    # Rename under both locks. A delayed worker can only remove this generation's private directory.
    root = Path(os.getenv("MEDIACRAWLER_ACCOUNT_PROFILE_ROOT", "browser_data/accounts")).resolve()
    path = root / account.platform / str(UUID(account.account_id))
    pending = path.with_name(f".{path.name}.cleanup-{UUID(account.cleanup_id)}")
    if (path.parent.parent != root or path.resolve() != path or Path(account.profile_path).absolute() != path
            or path.is_symlink() or pending.is_symlink() or pending.resolve() != pending):
        raise ValueError("账号目录校验失败")
    if path.exists():
        if pending.exists() or (path / ".mediacrawler.lock").is_symlink():
            raise ValueError("账号目录冲突")
        with locked_profile(path):
            path.rename(pending)
    return pending


def remove_local_files(directory, tokens):
    from .browser_verification import socket_path
    from .task_service import qr_path
    for token in tokens:
        qr_path(str(UUID(token))).unlink(missing_ok=True)
        socket_path(token).unlink(missing_ok=True)
    if directory.exists():
        shutil.rmtree(directory)


async def process_cleanup(repo):
    """Claim one ready cleanup. An expired claim can be resumed after a worker crash."""
    from . import douyin_pc
    from douyin_pc.protocol import PCError, connect
    model = m.CrawlerAccount
    eligible = (model.cleanup_action.is_not(None), model.cleanup_error.is_(None),
                (model.cleanup_until.is_(None) | (model.cleanup_until <= utcnow())))
    async with repo.sessions() as db:
        if not await db.scalar(select(model.account_id).where(*eligible).limit(1)):
            return False
    async with repo.write() as db:
        for account in await db.scalars(select(model).where(*eligible).order_by(model.account_id)):
            remote = douyin_pc.managed(account.platform)
            if remote and not (await douyin_pc.status(db))['online']:
                continue
            tids = [t.task_id for t in await bound_tasks(db, account)]
            if await db.scalar(select(m.CrawlerTaskShard.shard_id).where(
                m.CrawlerTaskShard.lease_token.is_not(None),
                (m.CrawlerTaskShard.task_id.in_(tids) | (m.CrawlerTaskShard.account_id == account.account_id))).limit(1)):
                continue
            if await db.scalar(select(m.CrawlerProxyLease.lease_id).where(
                m.CrawlerProxyLease.released_at.is_(None),
                (m.CrawlerProxyLease.task_id.in_(tids) | (m.CrawlerProxyLease.account_id == account.account_id))).limit(1)):
                continue
            aid, generation = account.account_id, account.cleanup_id
            try:
                directory = isolate_profile(account)
            except ProfileBusy:
                account.cleanup_error = "账号目录仍被占用，请稍后重试"
                return True
            except (ValueError, OSError):
                account.cleanup_error = "无法隔离账号目录，请核对目录及权限后重试"
                return True
            tokens = json.loads(account.cleanup_qr_json)
            account.cleanup_until = utcnow() + timedelta(minutes=5)
            break
        else:
            return False
    error = None
    retry = False
    try:
        if remote:
            async with connect() as channel:
                result = await channel.call('cleanup', account_id=aid, generation=generation)
                if not result.get('cleaned'):
                    raise PCError('cleanup')
        await asyncio.to_thread(remove_local_files, directory, tokens)
    except PCError as exc:
        retry = exc.code in ('busy', 'offline', 'connecting')
        error = str(exc)
    except (OSError, ValueError):
        error = "本地登录数据清理失败，请检查文件权限后重试"
    async with repo.write() as db:
        account = await db.get(model, aid)
        if account and account.cleanup_id == generation:
            account.cleanup_until = utcnow() + timedelta(seconds=10) if retry else None
            if retry:
                return True
            if error:
                account.cleanup_error = error
            else:
                await close_sessions(db, account)
    return True


async def restore(repo, account_id):
    async with repo.write() as db:
        account = await db.get(m.CrawlerAccount, account_id)
        if not account or account.login_status == "purged":
            raise KeyError(account_id)
        if account.cleanup_action:
            raise ValueError("账号正在清理，请稍后重试")
        if account.deleted_at:
            account.deleted_at = None
            account.login_required = True
        return {"status": "active"}


async def purge(repo, account_id=None):
    async with repo.write() as db:
        query = select(m.CrawlerAccount).where(m.CrawlerAccount.login_status != "purged")
        if account_id:
            query = query.where(m.CrawlerAccount.account_id == account_id)
        else:
            query = query.where(m.CrawlerAccount.deleted_at.is_not(None))
        rows = list(await db.scalars(query))
        for account in rows:
            if not account.deleted_at or account.cleanup_action:
                raise ValueError("仅能彻底删除回收站中已清理的账号")
            if account.source_id:
                source = await db.get(m.CrawlerSource, account.source_id)
                if source and source.is_personal:
                    await db.delete(source)
                    account.source_id = None
            if account.risk_state == "clear":
                await db.delete(account)
            else:
                # Keep only the audit identity needed to review an unresolved block on related tasks.
                account.name, account.login_status, account.profile_path = "已删除账号", "purged", ""
                account.nickname = account.remark = account.operations_json = None
                account.daily_budget = account.expires_at = None
        return {"purged": len(rows)}
