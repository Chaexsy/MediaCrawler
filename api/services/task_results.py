"""Read canonical result rows, including records collected before tasks existed."""

import csv
import io
import json
from urllib.parse import urlsplit, urlunsplit
from sqlalchemy import select, func, or_
from database import task_models as m
from database import models as r
from database.task_mapping import TABLES

RESULT_TABLES = {
    **TABLES,
    "bili": (r.BilibiliVideo, r.BilibiliVideoComment, "video_id"),
    "ks": (r.KuaishouVideo, r.KuaishouVideoComment, "video_id"),
    "zhihu": (r.ZhihuContent, r.ZhihuComment, "content_id"),
}


def safe_result(key, value):
    if key.endswith("_url") and isinstance(value, str):
        try:
            u = urlsplit(value)
            return urlunsplit((u.scheme, u.netloc, u.path, "", ""))
        except ValueError:
            return ""
    return value


def statement(platform, kind, task_id=None, keyword=None, account_id=None, shard_id=None, province=None, city=None):
    model, comments, content_key = RESULT_TABLES[platform]
    comment = kind == "comments"
    table = comments if comment else model
    if kind == "dynamics":
        table = r.BilibiliUpDynamic
    fields = [col for col in table.__table__.columns if col.key != "xsec_token"]
    query = select(*fields)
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
        if task_id or account_id:
            expressions.append(m.CrawlerTaskShard.target.contains(keyword, autoescape=True))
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
    return query.distinct().order_by(table.id.desc()), [col.key for col in fields]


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
        count = await db.scalar(
            select(func.count()).select_from(query.order_by(None).subquery())
        )
        rows = (await db.execute(query.limit(limit).offset(offset))).mappings()
        return {
            "items": [{k: safe_result(k, v) for k, v in row.items()} for row in rows],
            "total": count,
            "limit": limit,
            "offset": offset,
        }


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
                            else v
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
                        dict(row),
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
                                cell = WriteOnlyCell(sheet, value=safe_result(key, value))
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
