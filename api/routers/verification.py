"""Manual controls for the browser owned by a task's current worker lease."""

from fastapi import APIRouter, HTTPException, Request, Response
from pydantic import BaseModel
from uuid import UUID

from api.schemas.tasks import TaskResponse
from api.services.browser_verification import BrowserCommand, BrowserControlConflict, browser_command
from api.services.task_store import get_task_repository
from .tasks import checked

router = APIRouter(prefix="/tasks", tags=["manual-verification"])


class PendingCancel(BaseModel):
    session_id: UUID


def require_same_origin(request):
    origin = request.headers.get("origin")
    if origin and origin.rstrip("/") != str(request.base_url).rstrip("/"):
        raise HTTPException(403, "请从当前工作台打开人工验证窗口")


@router.post("/{task_id}/shards/{shard_id}/verification", response_model=TaskResponse)
async def open_verification(task_id: str, shard_id: str, request: Request):
    require_same_origin(request)
    return await checked(get_task_repository().reauthenticate(task_id, shard_id, manual=True))


@router.post("/{task_id}/shards/{shard_id}/verification/control")
async def control_browser(task_id: str, shard_id: str, command: BrowserCommand,
                          request: Request, response: Response):
    require_same_origin(request)
    response.headers["Cache-Control"] = "no-store"
    try:
        return await browser_command(get_task_repository(), task_id, shard_id, command)
    except BrowserControlConflict as exc:
        raise HTTPException(409, exc.detail) from None
    except KeyError:
        raise HTTPException(404, "记录不存在") from None
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from None


@router.post("/{task_id}/shards/{shard_id}/verification/cancel", response_model=TaskResponse)
async def cancel_preparing(task_id: str, shard_id: str, body: PendingCancel, request: Request):
    require_same_origin(request)
    return await checked(get_task_repository().cancel_pending_verification(task_id, shard_id, body.session_id))
