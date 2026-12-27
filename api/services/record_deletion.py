"""Explicit database record deletion, including shared task attribution."""

import hashlib
import json

from sqlalchemy import delete, select, or_, update

from database import task_models as m
from database.task_mapping import TABLES, scope_key
from .task_store import RESTING, report


async def selection(db, request):
    content, comments, key = TABLES[request.platform]
    model = comments if request.kind == "comments" else content
    rows = list(await db.scalars(select(model).where(model.id.in_(request.record_ids))))
    if len(rows) != len(set(request.record_ids)):
        raise ValueError("部分记录已被删除，请刷新列表后重新选择")
    content_ids = {getattr(row, key) for row in rows} if model == content else set()
    comment_ids = {row.comment_id for row in rows} if model == comments else set()
    if content_ids:
        comment_ids.update(
            await db.scalars(
                select(comments.comment_id).where(getattr(comments, key).in_(content_ids))
            )
        )
    # A selected parent comment includes descendants, even when they have their own task maps.
    frontier = comment_ids.copy()
    while frontier:
        children = (
            set(
                await db.scalars(
                    select(comments.comment_id).where(comments.parent_comment_id.in_(frontier))
                )
            )
            - comment_ids
        )
        comment_ids.update(children)
        frontier = children
    content_maps = list(
        await db.scalars(
            select(m.CrawlerTaskContentMap).where(
                m.CrawlerTaskContentMap.platform == request.platform,
                m.CrawlerTaskContentMap.content_id.in_(content_ids),
            )
        )
    )
    comment_maps = list(
        await db.scalars(
            select(m.CrawlerTaskCommentMap).where(
                m.CrawlerTaskCommentMap.platform == request.platform,
                or_(
                    m.CrawlerTaskCommentMap.comment_id.in_(comment_ids),
                    m.CrawlerTaskCommentMap.content_id.in_(content_ids),
                ),
            )
        )
    )
    if request.task_id:
        maps = comment_maps if model == comments else content_maps
        mapped = {
            getattr(row, "comment_id" if model == comments else "content_id")
            for row in maps
            if row.task_id == request.task_id
        }
        selected = {getattr(row, "comment_id" if model == comments else key) for row in rows}
        if not selected.issubset(mapped):
            raise ValueError("记录与当前任务的关联已变化，请刷新列表")
    tids = {row.task_id for row in content_maps + comment_maps}
    tasks = list(await db.scalars(select(m.CrawlerTask).where(m.CrawlerTask.task_id.in_(tids))))
    busy = set(
        await db.scalars(
            select(m.CrawlerTaskShard.task_id).where(
                m.CrawlerTaskShard.task_id.in_(tids),
                m.CrawlerTaskShard.lease_token.is_not(None),
            )
        )
    )
    blocked = [
        task.name for task in tasks if task.status not in RESTING or task.task_id in busy
    ]
    sources = []
    if content_ids:
        source = m.ContentSource
        sources = sorted((s.business_id, s.channel, s.last_seen_at.isoformat()) for s in await db.scalars(
            select(source).where(source.platform == request.platform, source.business_id.in_(content_ids))))
    fingerprint = hashlib.sha256(
        json.dumps(
            [
                request.platform,
                request.kind,
                sorted(set(request.record_ids)),
                request.task_id,
                sorted(content_ids),
                sorted(comment_ids),
                sorted(row.id for row in content_maps),
                sorted(row.id for row in comment_maps),
                sources,
            ],
            sort_keys=True,
        ).encode()
    ).hexdigest()
    impact = dict(
        selected_count=len(rows),
        content_count=len(content_ids),
        comment_count=len(comment_ids),
        tasks=[dict(task_id=t.task_id, name=t.name) for t in tasks],
        sources=sorted({channel for _, channel, _ in sources}),
        blocked_tasks=blocked,
        confirmation=fingerprint,
    )
    return impact, content_ids, comment_ids, content_maps, comment_maps, tasks


async def preview(repo, request):
    async with repo.write() as db:
        impact, *_ = await selection(db, request)
        return impact


async def remove(repo, request):
    async with repo.write() as db:
        impact, content_ids, comment_ids, content_maps, comment_maps, tasks = await selection(
            db, request
        )
        if impact["blocked_tasks"]:
            raise ValueError("请先暂停或停止相关任务并等待分片退出，再删除数据")
        if request.confirmation != impact["confirmation"]:
            raise ValueError("删除范围已变化，请重新核对删除预览")
        content, comments, key = TABLES[request.platform]
        for model, ids in (
            (m.CrawlerTaskCommentMap, [r.id for r in comment_maps]),
            (m.CrawlerTaskContentMap, [r.id for r in content_maps]),
        ):
            await db.execute(delete(model).where(model.id.in_(ids)))
        await db.execute(delete(comments).where(comments.comment_id.in_(comment_ids)))
        await db.execute(delete(content).where(getattr(content, key).in_(content_ids)))
        if content_ids:
            observation = m.WorkbuddyObservation
            await db.execute(update(observation).where(observation.platform == request.platform,
                observation.business_id.in_(content_ids)).values(deleted=True, raw_encrypted=None))
            await db.execute(delete(m.ContentSource).where(m.ContentSource.platform == request.platform,
                m.ContentSource.business_id.in_(content_ids)))
            await db.execute(delete(m.WorkbuddyMedia).where(m.WorkbuddyMedia.platform == request.platform,
                m.WorkbuddyMedia.result_id.in_(request.record_ids)))
            await db.execute(delete(m.CrawlerMediaJob).where(
                m.CrawlerMediaJob.platform == request.platform,
                m.CrawlerMediaJob.result_id.in_(request.record_ids)))
            await db.execute(delete(m.CrawlerContentChange).where(
                m.CrawlerContentChange.platform == request.platform,
                m.CrawlerContentChange.result_id.in_(request.record_ids)))
            await db.execute(delete(m.CrawlerQueryHit).where(
                m.CrawlerQueryHit.task_id.in_([t.task_id for t in tasks]),
                m.CrawlerQueryHit.content_id.in_(content_ids)))
        # Clear only completion markers for deleted content. Page cursors and cumulative
        # quota usage remain valid, and encountering the same item again cannot clash.
        scopes = [
            scope_key(stage, cid) for cid in content_ids for stage in ("detail", "comments")
        ]
        if scopes:
            await db.execute(
                delete(m.CrawlerCheckpoint).where(
                    m.CrawlerCheckpoint.task_id.in_([t.task_id for t in tasks]),
                    m.CrawlerCheckpoint.scope.in_(scopes),
                )
            )
        for task in tasks:
            report(
                db,
                task,
                f"数据库记录已删除，涉及内容 {len(content_ids)} 条、评论 {len(comment_ids)} 条",
                "records_deleted",
            )
        return impact
