"""Manual controls for the browser owned by a task's current worker lease."""

import asyncio
import base64
import json
import time
from collections import deque
from contextlib import suppress
from uuid import UUID

from fastapi import APIRouter, HTTPException, Request, Response, WebSocket, WebSocketDisconnect
from pydantic import BaseModel

from api.schemas.tasks import TaskResponse
from api.services.browser_verification import (
    BrowserCommand, BrowserControlConflict, VerificationEnded, browser_command, session_live, verification_snapshot,
)
from api.services.task_store import get_task_repository
from api.services.verification_notice import VerificationLink
from database.task_models import CrawlerRiskEvent
from .tasks import checked

router = APIRouter(prefix="/tasks", tags=["manual-verification"])
mobile_router = APIRouter(prefix="/verification/mobile", tags=["manual-verification"])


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
    return await run_command(task_id, shard_id, command)


async def run_command(task_id, shard_id, command, *, link=None):
    try:
        return await browser_command(get_task_repository(), task_id, shard_id, command, link=link)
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


def mobile_link(request: Request, response: Response):
    require_same_origin(request)
    response.headers["Cache-Control"] = "no-store"
    scheme, _, token = request.headers.get("Authorization", "").partition(" ")
    try:
        return VerificationLink.read(token if scheme.lower() == "bearer" else "")
    except ValueError as exc:
        raise HTTPException(410, str(exc)) from None


@mobile_router.post("")
async def mobile_status(request: Request, response: Response):
    link = mobile_link(request, response)
    repo = get_task_repository()
    ended = HTTPException(410, "本次验证已结束，请查看最新的任务状态")
    try:
        row, state = await verification_snapshot(repo, link.task_id, link.shard_id)
    except KeyError:
        raise ended from None
    if row.account_id != link.account_id:
        raise ended
    if not link.session_id:
        async with repo.sessions() as db:
            risk = await db.get(CrawlerRiskEvent, link.event_id)
            if (not risk or risk.resolved_at or risk.task_id != link.task_id or risk.shard_id != link.shard_id
                    or risk.account_id != link.account_id or risk.state != "verification"):
                raise ended
        return {"name": row.name, "message": "页面或媒体请求触发了安全验证，任务已暂停。请核对平台通知，在工作台的账号中心处理风险记录。"}
    if not link.matches(row, state):
        raise ended
    if state.get("phase") != "verified" and not session_live(row, state):
        raise ended
    fields = ("session_id", "phase", "message", "operation", "deadline", "first_seen_at", "checked_at", "last_result")
    return {"name": row.name, "verification": {key: state[key] for key in fields if key in state}}


@mobile_router.post("/control")
async def mobile_control(command: BrowserCommand, request: Request, response: Response):
    link = mobile_link(request, response)
    allowed = {"attach", "takeover", "detach", "frame", "pointer", "wheel", "key", "text", "refresh", "check"}
    if link.session_id != str(command.session_id) or command.action not in allowed:
        raise HTTPException(403, "此操作不属于当前验证链接")
    return await run_command(link.task_id, link.shard_id, command, link=link)


@router.websocket("/{task_id}/shards/{shard_id}/verification/frames")
async def desktop_frames(websocket: WebSocket, task_id: str, shard_id: str):
    await stream_frames(websocket, task_id, shard_id)


@mobile_router.websocket("/frames")
async def mobile_frames(websocket: WebSocket):
    await stream_frames(websocket)


async def stream_frames(ws: WebSocket, task_id=None, shard_id=None):
    """Negotiate duplex input, retaining the single-frame protocol for open workbenches."""
    scheme = "https" if ws.url.scheme == "wss" else "http"
    if ws.headers.get("origin") != f"{scheme}://{ws.url.netloc}":
        await ws.close(code=1008)
        return
    await ws.accept()
    try:
        hello = await asyncio.wait_for(ws.receive_json(), timeout=5)
        link = None
        if task_id is None:
            link = VerificationLink.read(hello.get("ticket", ""))
            task_id, shard_id = link.task_id, link.shard_id
        command = BrowserCommand.model_validate(hello["command"])
        if command.action != "frame" or (link and link.session_id != str(command.session_id)):
            raise ValueError("invalid frame request")
        repo = get_task_repository()
        if hello.get("stream") == 2:
            async def dispatch(request):
                return await browser_command(repo, task_id, shard_id, request, link=link)

            await interactive_stream(ws, command, dispatch)
            return

        previous = None
        fast_until = time.monotonic() + 1
        while True:
            started = time.monotonic()
            data = await browser_command(repo, task_id, shard_id, command, link=link)
            if data["image"] != previous:
                previous = data["image"]
                await ws.send_bytes(base64.b64decode(previous))
                async with asyncio.timeout(8):
                    while (message := await ws.receive_text()) != "ack":
                        if message != "active":
                            raise ValueError("invalid frame acknowledgement")
                        fast_until = time.monotonic() + 1.2
            interval = 0.09 if started < fast_until else 0.45
            delay = started + interval - time.monotonic()
            if delay > 0:
                try:
                    message = await asyncio.wait_for(ws.receive_text(), timeout=delay)
                    if message != "active":
                        raise ValueError("invalid frame signal")
                    fast_until = time.monotonic() + 1.2
                    await asyncio.sleep(max(0, started + 0.09 - time.monotonic()))
                except TimeoutError:
                    pass
    except WebSocketDisconnect:
        return
    except BrowserControlConflict as exc:
        await ws.send_json(exc.detail)
        await ws.close(code=1008)
    except VerificationEnded:
        await ws.send_json({"ended": True})
        await ws.close(code=1000)
    except (KeyError, ValueError, TimeoutError, TypeError, AttributeError):
        await ws.close(code=1008)


def pointer_command(message: str, frame: BrowserCommand) -> BrowserCommand:
    if len(message) > 160:
        raise ValueError("oversized pointer message")
    point = json.loads(message)
    if not isinstance(point, dict) or point.keys() != {"sequence", "event", "x", "y"}:
        raise ValueError("invalid pointer fields")
    return BrowserCommand(session_id=frame.session_id, controller_id=frame.controller_id,
                          control_version=frame.control_version, action="pointer", **point)


async def interactive_stream(ws, frame, dispatch):
    """Bound both directions independently so a slow display never stalls mouse-up."""
    pending = deque()
    input_ready = asyncio.Event()
    activity = asyncio.Event()
    frame_slots = asyncio.BoundedSemaphore(3)
    last_input = None
    fast_until = 0.0
    first = await dispatch(frame)
    await ws.send_json({"stream": 2})

    async def receive():
        nonlocal fast_until
        sequence = frame.sequence
        while True:
            message = await ws.receive_text()
            if message == "ack":
                frame_slots.release()
                continue
            fast_until = time.monotonic() + 0.6
            activity.set()
            if message == "active":
                continue
            command = pointer_command(message, frame)
            if command.sequence <= sequence:
                raise ValueError("out of order pointer input")
            sequence = command.sequence
            if pending and pending[-1].event == "move" and command.event in ("move", "up"):
                pending.pop()
            if len(pending) >= 8:
                raise ValueError("too many queued gestures")
            pending.append(command)
            input_ready.set()

    async def apply_input():
        nonlocal last_input
        while True:
            await input_ready.wait()
            command = pending.popleft()
            if not pending:
                input_ready.clear()
            last_input = command
            result = await dispatch(command)
            if command.event == "up":
                last_input = None
            await ws.send_json({"applied": command.sequence, **result})

    async def display():
        previous = None
        while True:
            await asyncio.wait_for(frame_slots.acquire(), timeout=8)
            started = time.monotonic()
            activity.clear()
            data = first if previous is None else await dispatch(frame)
            if data["image"] != previous:
                previous = data["image"]
                await ws.send_bytes(base64.b64decode(previous))
            else:
                frame_slots.release()
            if time.monotonic() >= fast_until:
                with suppress(TimeoutError):
                    await asyncio.wait_for(activity.wait(), timeout=0.45)
            await asyncio.sleep(max(0, started + 1 / 30 - time.monotonic()))

    tasks = [asyncio.create_task(worker()) for worker in (receive, apply_input, display)]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if last_input is not None:
            # A dropped connection can lose the user's release. The same lease, controller,
            # session and sequence checks still apply if another window has taken over.
            release = last_input.model_copy(update={"event": "up", "sequence": last_input.sequence + 1})
            with suppress(KeyError, ValueError, TimeoutError):
                await asyncio.wait_for(dispatch(release), timeout=2)
