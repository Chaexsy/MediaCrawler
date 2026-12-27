"""One-time, ID-bound intake rollout. The default mode only replays existing records."""
import argparse
import asyncio
import hashlib
import json
import time
from collections import Counter

from sqlalchemy import func, select

from api.services.task_store import get_task_repository, report
from database import bird_classification as birds, content_intake, task_models as m
from database.models import XhsNote

XHS = '49835c96-d3b6-4069-9983-8949b81e579e'
TARGETS = {
    XHS: ('xhs', '鹦鹉线索｜综合采集', 'paused', 4, 222, 900, 9),
    'e0922503-ac91-4cd6-bc09-3cf8919fd96f': ('dy', '鹦鹉线索｜抖音采集', 'draft', 0, 0, 0, 1),
    '116f5783-691a-4fc2-8f8d-e114df71701d': ('wb', '鹦鹉线索｜微博采集', 'draft', 0, 0, 0, 1),
}
EVENT = 'intake_rollout_20261224'


async def verify(db):
    tasks = []
    for task_id, expected in TARGETS.items():
        task = await db.get(m.CrawlerTask, task_id)
        if not task or (task.platform, task.name, task.status, task.run_number, task.content_count,
                        task.requests_used, task.current_page) != expected or task.next_run_at or task.schedule_enabled:
            raise ValueError('任务状态或进度已变化，请重新核对')
        shard = m.CrawlerTaskShard
        count, busy = (await db.execute(select(func.count(), func.count(shard.lease_token)).where(
            shard.task_id == task_id))).one()
        if count != 46 or busy:
            raise ValueError('分片数量或占用状态已变化')
        tasks.append(task)
    risk_ids = json.loads(tasks[0].risk_event_ids_json)
    if not risk_ids or not await db.scalar(select(m.CrawlerRiskEvent.event_id).where(
            m.CrawlerRiskEvent.event_id.in_(risk_ids), m.CrawlerRiskEvent.resolved_at.is_(None))):
        raise ValueError('账号风险状态已变化')
    return tasks


async def replay(db, apply):
    hits = m.CrawlerQueryHit
    current = set(await db.scalars(select(hits.content_id).where(
        hits.task_id == XHS, hits.run_number == 4, hits.first_hit.is_(True))))
    rows = list(await db.scalars(select(XhsNote)))
    if len(rows) != 1929 or len(current) != 222:
        raise ValueError('历史数据基线已变化')
    sources = {s.source_id: s for s in await db.scalars(select(m.CrawlerSource).where(
        m.CrawlerSource.platform == 'xhs', m.CrawlerSource.enabled.is_(True)))}
    summary = Counter()
    for row in rows:
        data = vars(row)
        decision = content_intake.local_decision(data)
        rejected = bool(decision and decision.excluded)
        summary['replayed'] += 1
        if row.note_id in current and row.bird_category in (birds.FOUND, birds.SEEN):
            summary['priority'] += 1
            if rejected:
                raise ValueError('重点候选存在误过滤')
            summary['preserved'] += 1
        if row.bird_category != birds.OTHER or row.withdrawn:
            continue
        summary['historical_other'] += 1
        source = sources.get(row.observed_source)
        if not source or row.observed_grant != source.version:
            continue
        summary['in_scope'] += 1
        if row.bird_method == '人工复核' and row.bird_input_hash == birds.fingerprint(birds.source_text(data)):
            decision = content_intake.Decision(birds.OTHER, '人工复核', '已复核')
            rejected = True
        if row.bird_review or row.lead_status != 'pending' or not rejected:
            summary['review'] += 1
            if apply and row.bird_method != '人工复核':
                # Keep the original evidence and classification. Hold ambiguous records for a person.
                row.bird_review = True
                row.bird_ai_status = '待人工复核'
                row.bird_updated_at = max(int(time.time() * 1000), (row.bird_updated_at or 0) + 1)
            continue
        summary['confirmed'] += 1
        if apply:
            key = content_intake.scope('xhs', row.note_id, source)
            await content_intake.remember(db, key, data, decision)
    if summary['priority'] != 34:
        raise ValueError('重点候选数量已变化')
    return dict(summary)


async def main(apply):
    repo = get_task_repository()
    try:
        async with (repo.write() if apply else repo.sessions()) as db:
            tasks = await verify(db)
            if apply and await db.scalar(select(m.CrawlerEvent.id).where(m.CrawlerEvent.event_type == EVENT)):
                print('already applied')
                return
            summary = await replay(db, apply)
            if apply:
                for task in tasks:
                    settings = json.loads(task.storage_json)
                    if settings.get('request_interval') != 5:
                        raise ValueError('原任务配置已变化')
                    settings.update(request_interval=2, enable_metadata=False, exclude_irrelevant=True)
                    task.storage_json = json.dumps(settings, ensure_ascii=False)
                    task.config_fingerprint = hashlib.sha256((task.config_fingerprint + task.storage_json).encode()).hexdigest()
                    report(db, task, '最小请求间隔 2 秒，开启无关过滤' + ('，关闭地点补查' if task.task_id == XHS else ''),
                           EVENT, details=summary if task.task_id == XHS else None)
        print(json.dumps(dict(applied=apply, **summary)))
    finally:
        await repo.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--apply', action='store_true')
    asyncio.run(main(parser.parse_args().apply))
