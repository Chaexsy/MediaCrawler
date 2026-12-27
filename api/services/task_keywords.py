"""Stage search edits across run boundaries while preserving historical shard ownership."""
import hashlib
import json

from sqlalchemy import select, update

from config.task_filters import keyword_plan, search_queries
from database import task_models as m

KEYS = ('keyword_groups', 'keyword_operator')


def rotations(cfg, previous_settings, queries):
    if cfg.get('rotation_groups') is not None:
        pairs = keyword_plan(cfg['filters'], cfg['rotation_groups'])['rotation_pairs'] if cfg['rotation_groups'] else []
    else:
        pairs = previous_settings.get('rotation_pairs', [])
    if pairs and (cfg['crawler_type'] != 'search' or not set(queries).issuperset(t for pair in pairs for t in pair)):
        raise ValueError('请保留任务配置中的轮换关键词')
    if not pairs:
        return {}
    index = previous_settings.get('rotation_index', 0) if pairs == previous_settings.get('rotation_pairs') else 0
    return dict(rotation_pairs=pairs, rotation_index=index)


def keywords(configuration):
    filters = json.loads(configuration['filters_json'])
    storage = json.loads(configuration['storage_json'])
    return dict(targets=json.loads(configuration['targets_json']),
                filters={k: filters[k] for k in KEYS if k in filters},
                rotation_pairs=storage.get('rotation_pairs', []))


def stage(task, configuration, *, explicit):
    current = keywords(vars(task))
    request = keywords(configuration)
    if request == current and not explicit:
        return False
    pending = None if request == current else json.dumps(request, ensure_ascii=False)
    if task.pending_keywords_json == pending:
        return False
    task.pending_keywords_json = pending
    return True


def snapshot(shards, filters):
    return json.dumps(dict(shards={s.shard_id: s.target for s in shards},
                           filters={k: filters[k] for k in KEYS if k in filters}), ensure_ascii=False)


async def apply_pending(db, task, shards):
    from .task_store import uid
    if not task.pending_keywords_json:
        return
    settings = json.loads(task.storage_json)
    filters = json.loads(task.filters_json)
    # Pre-migration runs used the active mapping. Freeze that view before retiring any shards.
    await db.execute(update(m.CrawlerTaskRun).where(
        m.CrawlerTaskRun.task_id == task.task_id, m.CrawlerTaskRun.query_snapshot_json.is_(None),
    ).values(query_snapshot_json=snapshot(shards, filters)))
    pending = json.loads(task.pending_keywords_json)
    for key in KEYS:
        filters.pop(key, None)
    filters.update(pending['filters'])
    queries = search_queries(pending['targets'], filters)
    by_target = {s.target: s for s in await db.scalars(select(m.CrawlerTaskShard).where(
        m.CrawlerTaskShard.task_id == task.task_id))}
    updated = []
    for index, term in enumerate(queries):
        shard = by_target.pop(term, None)
        if shard is None:
            shard = m.CrawlerTaskShard(task_id=task.task_id, shard_id=uid(), target=term)
            db.add(shard)
        shard.target_index = index
        updated.append(shard)
    for shard in by_target.values():
        shard.status, shard.target_index = 'retired', -1
    shards[:] = updated
    pairs = pending['rotation_pairs']
    if pairs != settings.get('rotation_pairs', []):
        settings.pop('rotation_pairs', None)
        settings.pop('rotation_index', None)
        if pairs:
            settings.update(rotation_pairs=pairs, rotation_index=0)
    task.storage_json = json.dumps(settings, ensure_ascii=False)
    task.filters_json = json.dumps(filters, ensure_ascii=False)
    task.targets_json = json.dumps(pending['targets'], ensure_ascii=False)
    task.pending_keywords_json = None
    task.config_fingerprint = hashlib.sha256((task.config_fingerprint + ':applied').encode()).hexdigest()
