"""Operator decisions and per-run yield from actual query hits."""
import json
from collections import defaultdict
from types import SimpleNamespace

from sqlalchemy import func, select

from config.task_filters import search_queries
from database import lead_state, task_models as m
from database.task_mapping import TABLES
from .task_store import iso


async def history(repo, platform, result_id):
    await repo.ensure_schema()
    change = m.CrawlerContentChange
    async with repo.sessions() as db:
        row = await db.get(TABLES[platform][0], result_id)
        if not row:
            raise KeyError(result_id)
        changes = await db.scalars(select(change).where(
            change.platform == platform, change.result_id == result_id,
            change.content_id == getattr(row, TABLES[platform][2]),
        ).order_by(change.version.desc()).limit(50))
        return dict(version=row.content_version, status=row.lead_status, last_response_id=row.last_response_id,
                    items=[dict(version=c.version, changed_at=iso(c.changed_at), status=c.status, reason=c.reason,
                                fields=json.loads(c.fields_json), response_id=c.response_id) for c in changes])


async def review(repo, platform, result_id, request):
    model, _, key = TABLES[platform]
    async with repo.write() as db:
        row = await db.get(model, result_id)
        if not row:
            raise KeyError(result_id)
        if row.content_version != request.version:
            raise ValueError("原帖或复核状态已更新，请重新打开详情后核对")
        if row.lead_status != request.status:
            from database.content_intake import invalidate
            await invalidate(db, platform, getattr(row, key))
            fields = ["lead_status"]
            row.lead_status = request.status
            if row.withdrawn != (request.status == "withdrawn"):
                fields.append("withdrawn")
                row.withdrawn = request.status == "withdrawn"
                row.reusable_detail = False
            lead_state.change(db, row, platform, getattr(row, key), fields, request.reason)
        return dict(version=row.content_version, status=row.lead_status, withdrawn=row.withdrawn,
                    last_modify_ts=row.last_modify_ts)


def buckets(shards, filters):
    """An AND expansion sent as one combined query cannot attribute matches to individual terms."""
    groups = filters.get("keyword_groups", [])
    membership = defaultdict(list)
    if len(groups) > 1 and filters.get("keyword_operator", "any") == "any":
        for index, group in enumerate(groups, 1):
            for query in search_queries([], {"keyword_groups": [group]}):
                membership[query].append(("group", f"第 {index} 组"))
    return {s.shard_id: [("query", s.target), *membership[s.target]] for s in shards}


def count_candidate(stats, hits, verified):
    # At most one entry per group, even when two terms in the same group match.
    admitted = defaultdict(int)
    for (kind, _), rows in hits.items():
        admitted[kind] += int(any(r.admitted for r in rows))
    for bucket, rows in hits.items():
        item = stats[bucket]
        item["candidates"] += 1
        item["reused"] += int(any(r.reused for r in rows))
        if not any(r.admitted for r in rows):
            continue
        item["admitted"] += 1
        item["new"] += int(any(r.first_hit for r in rows))
        item["verified"] += int(verified)
        shared = admitted[bucket[0]] > 1
        item["shared" if shared else "exclusive"] += 1
        item["exclusive_verified"] += int(verified and not shared)


async def keyword_yield(repo, task_id, run_number=None):
    await repo.ensure_schema()
    async with repo.sessions() as db:
        task = await db.get(m.CrawlerTask, task_id)
        if not task:
            raise KeyError(task_id)
        run = task.run_number if run_number is None else run_number
        if task.crawler_type != "search" or task.platform not in ("xhs", "dy", "wb") or not run:
            return dict(run_number=run, items=[])
        model, _, key = TABLES[task.platform]
        record = await db.get(m.CrawlerTaskRun, (task_id, run))
        if record and record.query_snapshot_json:
            snapshot = json.loads(record.query_snapshot_json)
            membership = buckets([SimpleNamespace(shard_id=key, target=term)
                                  for key, term in snapshot['shards'].items()], snapshot['filters'])
        else:
            membership = buckets(await repo.shards(db, task_id), json.loads(task.filters_json))
        usage = m.CrawlerRequestUsage
        attempts = dict((await db.execute(select(usage.shard_id, func.sum(usage.attempts)).where(
            usage.task_id == task_id, usage.run_number == run, usage.purpose != "refresh",
        ).group_by(usage.shard_id))).all())
        stats = {}
        for shard_id, labels in membership.items():
            for label in labels:
                item = stats.setdefault(label, dict(kind=label[0], label=label[1], requests=0, candidates=0,
                    admitted=0, new=0, exclusive=0, shared=0, verified=0, exclusive_verified=0, reused=0))
                item["requests"] += int(attempts.get(shard_id, 0))
        hit = m.CrawlerQueryHit
        rows = await db.stream(select(hit.content_id, hit.shard_id, hit.admitted, hit.reused, hit.first_hit,
            model.lead_status, model.withdrawn).outerjoin(model, getattr(model, key) == hit.content_id).where(
                hit.task_id == task_id, hit.run_number == run).order_by(hit.content_id).execution_options(yield_per=500))
        current, verified, hits = None, False, defaultdict(list)
        async for row in rows:
            if current != row.content_id:
                count_candidate(stats, hits, verified)
                current, hits = row.content_id, defaultdict(list)
                verified = row.lead_status == "verified" and not row.withdrawn
            for label in membership.get(row.shard_id, []):
                hits[label].append(row)
        count_candidate(stats, hits, verified)
        for item in stats.values():
            item["requests_per_verified"] = round(item["requests"] / item["verified"], 2) if item["verified"] else None
        return dict(run_number=run, items=list(stats.values()))
