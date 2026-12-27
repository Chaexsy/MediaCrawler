"""Transactional task deletion and retryable cleanup of task-owned files."""

import asyncio
import shutil
from pathlib import Path
from uuid import UUID, uuid4

from sqlalchemy import delete, select
from database import task_models as m
from database.task_mapping import TABLES
from .task_store import RESTING, report

DATA_ROOT = Path(__file__).resolve().parents[2] / "data" / "tasks"


async def remove(repo, tid, *, delete_task=False, delete_results=True):
    counts = {
        "content_deleted": 0,
        "comments_deleted": 0,
        "content_unlinked": 0,
        "comments_unlinked": 0,
    }
    async with repo.write() as db:
        task = await db.get(m.CrawlerTask, tid)
        if not task:
            if delete_task:
                return {**counts, "deleted": True}
            raise KeyError(tid)
        shards = await repo.shards(db, tid)
        if task.status not in RESTING or any(s.lease_token for s in shards):
            raise ValueError("请先停止任务，等待所有分片退出后再删除")
        if task.save_option == "mongodb" and delete_results:
            raise ValueError("MongoDB 副本需单独清理，请先导出并处理该副本")
        if task.platform in TABLES:
            content, comments, key = TABLES[task.platform]
            # Remove comments first. Any remaining comment keeps its parent content alive.
            for model, mapping, business_key, map_key, label in (
                (comments, m.CrawlerTaskCommentMap, "comment_id", "comment_id", "comments"),
                (content, m.CrawlerTaskContentMap, key, "content_id", "content"),
            ):
                ids = select(getattr(mapping, map_key)).where(
                    mapping.task_id == tid, mapping.platform == task.platform
                )
                counts[label + "_unlinked"] = len((await db.scalars(ids)).all())
                if delete_results:
                    shared = (
                        select(mapping.id)
                        .where(
                            mapping.task_id != tid,
                            mapping.platform == task.platform,
                            getattr(mapping, map_key) == getattr(model, business_key),
                        )
                        .exists()
                    )
                    query = delete(model).where(getattr(model, business_key).in_(ids), ~shared)
                    if label == "content":
                        query = query.where(
                            ~select(comments.id)
                            .where(getattr(comments, key) == getattr(content, key))
                            .exists()
                        )
                        if task.platform in ("xhs", "dy", "wb"):
                            source = m.ContentSource
                            query = query.where(~select(source.business_id).where(
                                source.platform == task.platform, source.business_id == getattr(content, key),
                                source.channel == 'workbuddy').exists())
                            owned = select(content.id).where(query.whereclause)
                            removed = list(await db.scalars(select(getattr(content, key)).where(query.whereclause)))
                            if removed:
                                await db.execute(delete(source).where(source.platform == task.platform,
                                    source.channel == 'glimmer', source.business_id.in_(removed)))
                            await db.execute(delete(m.CrawlerContentChange).where(
                                m.CrawlerContentChange.platform == task.platform,
                                m.CrawlerContentChange.result_id.in_(owned),
                            ).execution_options(synchronize_session=False))
                    result = await db.execute(query.execution_options(synchronize_session=False))
                    counts[label + "_deleted"] = result.rowcount
        # Outbox is committed together with the database changes. A restart retries cleanup.
        if not await db.get(m.CrawlerArtifactCleanup, tid):
            db.add(m.CrawlerArtifactCleanup(task_id=tid, cleanup_id=str(uuid4())))
        await db.execute(delete(m.CrawlerIntakeReview).where(m.CrawlerIntakeReview.task_id == tid))
        if delete_task:
            # Explicit dependent deletes also work on SQLite connections without FK pragmas.
            for model in (
                m.CrawlerAccountSwitch,
                m.CrawlerProxyLease,
                m.CrawlerCheckpoint,
                m.CrawlerTaskContentMap,
                m.CrawlerMediaJob,
                m.CrawlerTaskRun,
                m.CrawlerQueryHit,
                m.CrawlerTaskCommentMap,
                m.CrawlerTaskLog,
                m.CrawlerEvent,
                m.CrawlerTaskShard,
            ):
                await db.execute(delete(model).where(model.task_id == tid))
            await db.delete(task)
        else:
            await repo.reset_progress(db, task, shards)
            report(db, task, "任务数据已清理，进度已重置，可重新开始", "data_deleted")
    return {**counts, "deleted": delete_task, "cleanup_pending": True}


async def cleanup_artifacts(repo):
    async with repo.sessions() as db:
        pending = list(await db.scalars(select(m.CrawlerArtifactCleanup.task_id)))
    for tid in pending:
        try:
            async with repo.write() as db:
                entry = await db.get(m.CrawlerArtifactCleanup, tid)
                if not entry:
                    continue
                cleanup_id = entry.cleanup_id
                # Rename under the queue lock, then remove outside it so other workers can heartbeat.
                if str(UUID(tid)) != tid:
                    continue
                root = DATA_ROOT.resolve()
                directory = root / tid
                quarantine_root = root / ".cleanup"
                quarantine = quarantine_root / tid
                if (
                    directory.is_symlink()
                    or directory.resolve().parent != root
                    or quarantine_root.is_symlink()
                    or quarantine.is_symlink()
                ):
                    continue
                if directory.exists():
                    quarantine_root.mkdir(parents=True, exist_ok=True)
                    directory.rename(quarantine)
            if quarantine.exists():
                await asyncio.to_thread(shutil.rmtree, quarantine)
            async with repo.write() as db:
                await db.execute(
                    delete(m.CrawlerArtifactCleanup).where(
                        m.CrawlerArtifactCleanup.task_id == tid,
                        m.CrawlerArtifactCleanup.cleanup_id == cleanup_id,
                    )
                )
        except OSError:
            # Keep the outbox entry for the next scheduler pass.
            continue


async def hidden_task_files(repo):
    async with repo.sessions() as db:
        return set(await db.scalars(select(m.CrawlerArtifactCleanup.task_id)))
