"""Preview stored images, preferring downloaded copies over expiring CDN links."""

import json
import asyncio
import re
from urllib.parse import quote, urlsplit, urlunsplit

from sqlalchemy import select

from api.services.task_results import RESULT_TABLES
from database import task_models as m
from . import media_store

IMAGE_TYPES = {".jpg", ".jpeg", ".png", ".webp", ".gif", ".avif"}


def image_urls(value):
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (ValueError, TypeError):
            parsed = None
        if parsed is not None and parsed != value:
            return image_urls(parsed)
        return [
            url.strip()
            for url in re.split(r",(?=\s*(?:https?:)?//)|[\r\n]+", value)
            if url.strip()
        ]
    if isinstance(value, list):
        return [url for entry in value for url in image_urls(entry)]
    if isinstance(value, dict):
        return image_urls(
            value.get("url_default") or value.get("url") or value.get("url_list") or []
        )
    return []


async def images(repo, platform, record_id, kind):
    from api.routers.data import DATA_DIR, hidden_file, pending_cleanup

    content, comments, key = RESULT_TABLES[platform]
    model = comments if kind == "comments" else content
    async with repo.sessions() as db:
        row = await db.get(model, record_id)
        if not row:
            raise KeyError(record_id)
        if getattr(row, "withdrawn", False):
            return {"images": []}
        if kind == "content" and getattr(row, "media_status", None):
            return {"images": [dict(index=index, source="minio", url=f"/api/data/records/{platform}/{record_id}/images/{index}")
                               for index, _ in enumerate(media_store.object_keys(row))]}
        urls = image_urls(
            getattr(row, "pictures" if kind == "comments" else "image_list", None)
        )
        business_id = str(getattr(row, key) or "")
        mappings = list(
            await db.scalars(
                select(m.CrawlerTaskContentMap).where(
                    m.CrawlerTaskContentMap.platform == platform,
                    m.CrawlerTaskContentMap.content_id == business_id,
                )
            )
        )
    result, covered = [], set()
    root = DATA_DIR.resolve()
    if kind == "content" and re.fullmatch(r"[a-zA-Z0-9_-]+", business_id):
        directories = [root / platform / "media" / business_id]
        directories += [
            root / "tasks" / row.task_id / row.shard_id / platform / "media" / business_id
            for row in mappings
            if row.shard_id
        ]
        hidden = await pending_cleanup()
        for directory in directories:
            if not directory.resolve().is_relative_to(root):
                continue
            for path in sorted(directory.glob("*")):
                if (
                    path.suffix.lower() not in IMAGE_TYPES
                    or not path.is_file()
                    or not path.resolve().is_relative_to(root)
                ):
                    continue
                relative = path.relative_to(root).as_posix()
                if hidden_file(relative, hidden):
                    continue
                index = (
                    int(path.stem) - 1
                    if path.stem.isdigit()
                    else 0 if path.stem == "cover" else path.name
                )
                if index in covered:
                    continue
                covered.add(index)
                result.append(
                    dict(
                        url="/api/data/images/" + quote(relative, safe="/"),
                        source="local",
                        index=index,
                    )
                )
    for index, url in enumerate(urls):
        if index in covered:
            continue
        try:
            parsed = urlsplit("https:" + url if url.startswith("//") else url)
            if (
                parsed.scheme not in ("http", "https")
                or not parsed.hostname
                or parsed.username
                or parsed.password
            ):
                continue
            result.append(
                dict(
                    url=urlunsplit(("https", parsed.netloc, parsed.path, parsed.query, "")),
                    source="remote",
                    index=index,
                )
            )
        except ValueError:
            continue
    return {"images": sorted(result, key=lambda item: str(item["index"]).zfill(8))}


async def stored_image(repo, platform, record_id, index):
    async with repo.sessions() as db:
        row = await db.get(RESULT_TABLES[platform][0], record_id)
        keys = media_store.object_keys(row) if row and not row.withdrawn else []
        if not 0 <= index < len(keys):
            raise KeyError(record_id)
    try:
        return await asyncio.to_thread(media_store.read_image, platform, keys[index])
    except media_store.STORAGE_ERRORS:
        raise KeyError(record_id) from None
