"""Browse metadata and explicitly retrieve complete retained platform responses."""
import asyncio
import json
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import JSONResponse, Response
from sqlalchemy import func, select
from api.services.task_store import get_task_repository, public
from database.raw_models import RawResponse
from database.raw_archive import read_archive

router = APIRouter(prefix="/data/raw-responses", tags=["data"])
PLATFORMS = Literal["xhs", "dy", "wb", "tieba", "bili", "ks", "zhihu"]


@router.get("")
async def list_raw_responses(platform: PLATFORMS, task_id: UUID | None = None,
                             limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0)):
    repo = get_task_repository()
    await repo.ensure_schema()
    query = select(RawResponse).where(RawResponse.platform == platform)
    if task_id:
        query = query.where(RawResponse.task_id == str(task_id))
    async with repo.sessions() as db:
        total = await db.scalar(select(func.count()).select_from(query.subquery()))
        rows = await db.scalars(query.order_by(RawResponse.captured_at.desc(), RawResponse.response_id).limit(limit).offset(offset))
        return {"items": [public(row, {"archive_path", "archive_encoding"}) for row in rows],
                "total": total, "limit": limit, "offset": offset}


@router.get("/{response_id}")
async def get_raw_response(response_id: UUID, format: Literal["body", "envelope", "preview"] = "body"):
    repo = get_task_repository()
    await repo.ensure_schema()
    async with repo.sessions() as db:
        row = await db.get(RawResponse, str(response_id))
    if row is None:
        raise HTTPException(404, "原始响应不存在")
    try:
        payload, body = await asyncio.to_thread(read_archive, row)
    except Exception:
        raise HTTPException(503, "原始归档暂时无法读取，请检查共享存储及运行时密钥") from None
    if format == "preview":
        # Preview is bounded independently of the complete archive/download.
        shown = body[:100_000]
        return JSONResponse({"text": shown.decode("utf-8", errors="replace"), "truncated": len(body) > len(shown),
                             "body_size": len(body), "body_sha256": row.body_sha256},
                            headers={"Cache-Control": "no-store"})
    content = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8") if format == "envelope" else body
    suffix = "json" if format == "envelope" else "bin"
    return Response(content, media_type="application/octet-stream", headers={
        "Content-Disposition": f'attachment; filename="{response_id}.{suffix}"',
        "X-Content-Type-Options": "nosniff", "Cache-Control": "no-store",
        "Content-Security-Policy": "sandbox",
    })
