"""Read canonical result rows, including records collected before tasks existed."""

import csv
import io
import json
from urllib.parse import urlsplit, urlunsplit
from sqlalchemy import case, select, func, or_
from database import task_models as m
from database import models as r, lead_state
from database.task_mapping import TABLES

RESULT_TABLES = {
    **TABLES,
    "bili": (r.BilibiliVideo, r.BilibiliVideoComment, "video_id"),
    "ks": (r.KuaishouVideo, r.KuaishouVideoComment, "video_id"),
    "zhihu": (r.ZhihuContent, r.ZhihuComment, "content_id"),
}


def safe_result(key, value):
    if key == "image_object_keys":
        return json.loads(value or "[]")
    if key.endswith("_url") and isinstance(value, str):
        try:
            u = urlsplit(value)
            return urlunsplit((u.scheme, u.netloc, u.path, "", ""))
        except ValueError:
            return ""
    return value


def group_identical_posts(query, table, fields):
    # One post may be mapped to multiple tasks. Filter and uniquify IDs before counting text matches.
    columns = [table.id, table.text_sha256]
    if hasattr(table, "lead_status"):
        columns.append(table.lead_status)
    posts = query.with_only_columns(*columns).distinct().subquery().c
    representative = func.min(posts.id)
    if "lead_status" in posts:
        active_id = case((posts.lead_status.in_(lead_state.OPEN_STATES), posts.id))
        representative = func.coalesce(func.min(active_id), representative)
    # An incomplete or empty body gets its own group, even when another title matches.
    separate_id = case((posts.text_sha256.is_(None), posts.id))
    groups = select(representative.label("post_id"), func.count().label("identical_count")).group_by(
        posts.text_sha256, separate_id
    ).subquery()
    return select(*fields, groups.c.identical_count).join(groups, groups.c.post_id == table.id)


def statement(platform, kind, task_id=None, keyword=None, account_id=None, shard_id=None, province=None, city=None,
              lead_status=None, deduplicate=False, bird_category=None, bird_review=None, priority_first=False,
              bird_reward=None, source=None):
    model, comments, content_key = RESULT_TABLES[platform]
    comment = kind == "comments"
    table = comments if comment else model
    if kind == "dynamics":
        table = r.BilibiliUpDynamic
    internal = lead_state.PRIVATE_FIELDS | {"xsec_token", "bird_input_hash", "bird_checked_ts"}
    fields = [col for col in table.__table__.columns if col.key not in internal]
    scoped = kind == 'content' and platform in ('xhs', 'dy', 'wb')
    if scoped:
        channels = m.ContentSource
        match = select(channels.channel).where(channels.platform == platform,
            channels.business_id == getattr(table, content_key)).correlate(table)
        imported = match.where(channels.channel == 'workbuddy').exists()
        online = match.where(channels.channel == 'glimmer').exists()
        fields.append(case((imported & online, 'both'), (imported, 'workbuddy'), else_='glimmer').label('data_source'))
        fields.append(match.with_only_columns(channels.keywords).where(
            channels.channel == 'workbuddy').scalar_subquery().label('workbuddy_keywords'))
        from database.workbuddy import FIRST_IMPORT
        changes = m.CrawlerContentChange
        preexisting = select(changes.version).where(
            changes.platform == platform, changes.result_id == table.id,
            changes.version == 1, changes.reason == FIRST_IMPORT).correlate(table).exists()
        fields.append((online & imported & preexisting).label('workbuddy_first'))
    query = select(*fields)
    if source and scoped:
        query = query.where({'glimmer': online | ~imported, 'workbuddy': imported, 'both': imported & online}[source])
    if bird_category:
        query = query.where(table.bird_category == bird_category)
    if bird_reward:
        query = query.where(table.bird_reward == bird_reward)
    if bird_review is not None:
        query = query.where(table.bird_review.is_(bird_review))
    if lead_status and hasattr(table, "lead_status"):
        query = query.where(table.lead_status == lead_status)
    if task_id or account_id:
        mapping = m.CrawlerTaskCommentMap if comment else m.CrawlerTaskContentMap
        key = "comment_id" if comment else content_key
        map_id = mapping.comment_id if comment else mapping.content_id
        query = query.join(
            mapping, (map_id == getattr(table, key)) & (mapping.platform == platform)
        )
        if task_id:
            query = query.where(mapping.task_id == task_id)
        if shard_id:
            query = query.where(mapping.shard_id == shard_id)
        if account_id:
            query = query.where(mapping.account_id == account_id)
        query = query.outerjoin(
            m.CrawlerTaskShard, mapping.shard_id == m.CrawlerTaskShard.shard_id
        )
    if keyword:
        expressions = [
            getattr(table, k).contains(keyword, autoescape=True)
            for k in ("title", "desc", "content", "content_text", "text", "source_keyword")
            if hasattr(table, k)
        ]
        if scoped:
            expressions.append(match.where(channels.keywords.contains(keyword, autoescape=True)).exists())
        if task_id or account_id:
            expressions.append(m.CrawlerTaskShard.target.contains(keyword, autoescape=True))
        if task_id and not comment:
            hit, shard = m.CrawlerQueryHit, m.CrawlerTaskShard
            expressions.append(select(hit.content_id).join(shard, shard.shard_id == hit.shard_id).where(
                hit.task_id == task_id, hit.admitted.is_(True), hit.content_id == getattr(table, content_key),
                shard.target.contains(keyword, autoescape=True)).correlate(table).exists())
        if comment:
            query = query.join(
                model, getattr(model, content_key) == getattr(table, content_key)
            )
            expressions.append(model.source_keyword.contains(keyword, autoescape=True))
        query = query.where(or_(*expressions))
    for field, value in ((table.province, province), (table.city, city)):
        if value == "__unknown__":
            query = query.where(or_(field.is_(None), field == ""))
        elif value:
            query = query.where(field == value)
    if deduplicate and kind == "content" and hasattr(table, "text_sha256"):
        query = group_identical_posts(query, table, fields)
    else:
        query = query.distinct()
    if priority_first:
        query = query.order_by(table.bird_priority.desc())
    return query.order_by(table.id.desc()), list(query.selected_columns.keys())


async def regions(repo, query):
    source = query.order_by(None).subquery()
    async with repo.sessions() as db:
        rows = (await db.execute(select(source.c.province, source.c.city).distinct())).all()
    return {
        "provinces": sorted({province for province, _ in rows if province}),
        "cities": sorted({city for _, city in rows if city}),
    }


async def results(repo, query, limit, offset):
    async with repo.sessions() as db:
        source = query.order_by(None).subquery()
        counts = select(func.count()).select_from(source)
        grouped = "identical_count" in source.c
        if grouped:
            counts = counts.add_columns(func.sum(source.c.identical_count))
        totals = (await db.execute(counts)).one()
        rows = (await db.execute(query.limit(limit).offset(offset))).mappings()
        page = {
            "items": [{k: safe_result(k, v) for k, v in row.items()} for row in rows],
            "total": totals[0],
            "limit": limit,
            "offset": offset,
        }
        if grouped:
            page["original_total"] = int(totals[1] or 0)
        return page


async def export(repo, query, fields, fmt):
    # One snapshot and server-side cursor for the whole download.
    buf = io.StringIO()
    writer = csv.writer(buf)
    if fmt == "csv":
        writer.writerow(fields)
        yield ("\ufeff" + buf.getvalue()).encode()
    else:
        yield b"["
    first = True
    async with repo.sessions() as db:
        cursor = await db.stream(query.execution_options(yield_per=200))
        async for row in cursor.mappings():
            clean = {k: safe_result(k, v) for k, v in row.items()}
            if fmt == "csv":
                buf.seek(0)
                buf.truncate(0)
                writer.writerow(
                    [
                        (
                            "'" + v
                            if isinstance(v, str) and v[:1] in ("=", "+", "-", "@", "\t", "\r")
                            else json.dumps(v, ensure_ascii=False) if isinstance(v, list) else v
                        )
                        for v in clean.values()
                    ]
                )
                yield buf.getvalue().encode()
            else:
                yield (("" if first else ",") + json.dumps(clean, ensure_ascii=False)).encode()
                first = False
    if fmt == "json":
        yield b"]"


async def materialize(repo, task, shard, directory):
    """Rebuild each shard's files from committed rows, including on resume after a partial write."""
    from openpyxl import Workbook
    from openpyxl.cell import WriteOnlyCell
    from tempfile import NamedTemporaryFile
    from pathlib import Path
    from database.task_mapping import boundary

    directory.mkdir(parents=True, exist_ok=True)
    fmt = task.save_option
    for kind in ("content", "comments"):
        query, fields = statement(task.platform, kind, task.task_id, shard_id=shard.shard_id)
        if fmt == "mongodb":
            from database.mongodb_store_base import MongoDBStoreBase

            mongo = MongoDBStoreBase(
                collection_prefix={"wb": "weibo", "dy": "douyin"}.get(
                    task.platform, task.platform
                )
            )
            key = "comment_id" if kind == "comments" else TABLES[task.platform][2]
            async with repo.sessions() as db:
                for row in (await db.execute(query)).mappings():
                    await boundary()
                    if not await mongo.save_or_update(
                        "comments" if kind == "comments" else "contents",
                        {key: row[key]},
                        {k: safe_result(k, v) for k, v in row.items()},
                    ):
                        raise RuntimeError("MongoDB 写入失败")
            continue
        suffix = "xlsx" if fmt == "excel" else fmt
        target = directory / f"{task.platform}_{kind}.{suffix}"
        with NamedTemporaryFile(dir=directory, delete=False, suffix=".partial") as temp:
            temporary = Path(temp.name)
        try:
            if fmt in ("csv", "json"):
                with temporary.open("wb") as output:
                    async for chunk in export(repo, query, fields, fmt):
                        output.write(chunk)
            else:
                async with repo.sessions() as db:
                    rows = (await db.execute(query)).mappings()
                    if fmt == "jsonl":
                        with temporary.open("w", encoding="utf8") as output:
                            for row in rows:
                                print(
                                    json.dumps(
                                        {k: safe_result(k, v) for k, v in row.items()},
                                        ensure_ascii=False,
                                    ),
                                    file=output,
                                )
                    elif fmt == "excel":
                        book = Workbook(write_only=True)
                        sheet = book.create_sheet(kind)
                        sheet.append(fields)
                        for row in rows:
                            cells = []
                            for key, value in row.items():
                                clean = safe_result(key, value)
                                cell = WriteOnlyCell(sheet, value=json.dumps(clean) if isinstance(clean, list) else clean)
                                if isinstance(value, str):
                                    cell.data_type = "s"
                                cells.append(cell)
                            sheet.append(cells)
                        book.save(temporary)
                    else:
                        raise ValueError("未知存储类型")
            # Publish only while fenced, so a stale generation cannot overwrite its successor.
            from database.task_mapping import ownership

            async with ownership():
                temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
