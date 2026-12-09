"""Save responses before parsing or admission, and retain every received version."""
import asyncio
import base64
import gzip
import hashlib
import json
import os
from contextvars import ContextVar
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from .raw_models import RawResponse

collection_context = ContextVar("raw_collection_context", default=None)


class RawArchiveError(BaseException):
    """Fatal storage failure: adapters must not swallow it and advance a checkpoint."""


def archive_root():
    return Path(os.getenv("MEDIACRAWLER_RAW_DIR", "data/raw_responses")).resolve()


def _write_archive(relative, payload, encrypted):
    from api.services.secrets import cipher

    data = gzip.compress(json.dumps(payload, ensure_ascii=False).encode("utf-8"), mtime=0)
    if encrypted:
        data = cipher().encrypt(data)
    target = archive_root() / relative
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = target.with_suffix(".partial")
    with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as output:
        output.write(data)
        output.flush()
        os.fsync(output.fileno())
    os.replace(temporary, target)
    if os.name == "posix":
        descriptor = os.open(target.parent, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


async def capture(platform, method, url, body, *, status=None, headers=(), source_kind="http"):
    """Durably commit full bytes and response metadata before returning to the adapter."""
    from api.services.task_store import get_task_repository
    from var import source_keyword_var

    try:
        if not isinstance(body, bytes):
            raise TypeError("Response body must be bytes")
        captured = datetime.now(timezone.utc)
        rid = str(uuid4())
        header_items = list(headers.items()) if isinstance(headers, dict) else list(headers)
        kind = next((value for name, value in header_items if name.lower() == "content-type"), "")
        parsed = urlsplit(str(url))
        endpoint = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, "", ""))
        encrypted = bool(os.getenv("MEDIACRAWLER_SESSION_KEY"))
        # Managed tasks always use the same runtime encryption key as their accounts.
        if os.getenv("MEDIACRAWLER_LEASE") and not encrypted:
            raise ValueError("Missing runtime encryption key")
        relative = f"{platform}/{captured:%Y/%m/%d}/{rid}.raw"
        metadata = dict(
            response_id=rid, platform=platform, method=method.upper(), endpoint=endpoint,
            status_code=status, source_kind=source_kind, content_type=kind,
            body_size=len(body), body_sha256=hashlib.sha256(body).hexdigest(),
            captured_at=captured.replace(tzinfo=None), keyword=source_keyword_var.get("") or None,
        )
        metadata.update(collection_context.get() or {})
        payload = {**metadata, "captured_at": captured.isoformat(), "url": str(url),
                   "headers": header_items, "body_base64": base64.b64encode(body).decode("ascii"),
                   "schema_version": 1, "archive_path": relative,
                   "archive_encoding": "fernet+gzip" if encrypted else "gzip"}
        # The complete self-describing file survives even if the index database is unavailable.
        await asyncio.to_thread(_write_archive, relative, payload, encrypted)
        repo = get_task_repository()
        await repo.ensure_schema()
        async with repo.sessions.begin() as db:
            db.add(RawResponse(**metadata, archive_path=relative,
                               archive_encoding="fernet+gzip" if encrypted else "gzip"))
        return rid
    except Exception:
        # Preserve an already-written archive if the index transaction fails. Never log its data.
        raise RawArchiveError("原始响应保存失败，采集已中断，请检查存储、数据库和加密密钥") from None


async def capture_http(platform, method, url, response):
    """Accept fully-read HTTPX/requests responses, including redirect history."""
    response_id = None
    for item in [*getattr(response, "history", ()), response]:
        headers = getattr(item, "headers", {})
        if hasattr(headers, "raw"):
            header_items = [(name.decode("latin-1"), value.decode("latin-1")) for name, value in headers.raw]
        elif getattr(item, "raw", None) is not None:
            header_items = list(item.raw.headers.items())
        else:
            header_items = list(dict(headers).items())
        body = getattr(item, "content", None)
        if not isinstance(body, bytes):
            body = item.text.encode("utf-8")
        response_url = str(getattr(item, "url", None) or url)
        response_id = await capture(platform, method, response_url, body, status=item.status_code, headers=header_items)
    return response_id


async def capture_playwright(platform, method, url, response):
    body = await response.body()
    headers = [(item["name"], item["value"]) for item in response.headers_array]
    return await capture(platform, method, response.url or url, body, status=response.status, headers=headers)


def read_archive(row):
    from api.services.secrets import cipher

    root = archive_root()
    path = (root / row.archive_path).resolve()
    if not path.is_relative_to(root):
        raise ValueError("Invalid archive path")
    data = path.read_bytes()
    if row.archive_encoding == "fernet+gzip":
        data = cipher().decrypt(data)
    payload = json.loads(gzip.decompress(data))
    body = base64.b64decode(payload["body_base64"], validate=True)
    if hashlib.sha256(body).hexdigest() != row.body_sha256 or len(body) != row.body_size:
        raise ValueError("Archive checksum mismatch")
    return payload, body


async def rebuild_index():
    """Recover a committed response file whose index transaction failed."""
    from api.services.task_store import get_task_repository
    from api.services.secrets import cipher

    repo = get_task_repository()
    await repo.ensure_schema()
    restored = 0
    for path in archive_root().glob("*/*/*/*/*.raw"):
        rid = path.stem
        async with repo.sessions.begin() as db:
            if await db.get(RawResponse, rid):
                continue
            data = await asyncio.to_thread(path.read_bytes)
            if not data.startswith(b"\x1f\x8b"):
                data = cipher().decrypt(data)
            payload = json.loads(gzip.decompress(data))
            values = {key: payload.get(key) for key in RawResponse.__table__.columns.keys()}
            values["captured_at"] = datetime.fromisoformat(values["captured_at"]).replace(tzinfo=None)
            row = RawResponse(**values)
            if row.response_id != rid or row.archive_path != path.relative_to(archive_root()).as_posix():
                raise ValueError("Archive identity mismatch")
            await asyncio.to_thread(read_archive, row)
            db.add(row)
            restored += 1
    return restored


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Recover retained raw response indexes")
    parser.add_argument("--reindex", action="store_true", required=True)
    parser.parse_args()
    print("Recovered response indexes", asyncio.run(rebuild_index()))
