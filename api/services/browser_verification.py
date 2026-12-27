"""Task-fenced manual browser control over the existing shared Unix socket volume."""

import asyncio
import base64
import json
import os
import time
from contextlib import suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field
from playwright.async_api import Error as PlaywrightError, TimeoutError as PlaywrightTimeoutError
from sqlalchemy import select
import httpx
from tools.platform_errors import PlatformAccessError
from tools.browser_environment import VIEWPORT
from douyin_pc.protocol import PCError
from tools.request_guard import confirmed_response, manual_confirmation

from api.services.task_store import get_task_repository, report, utcnow
from api.services.verification_notice import notify_verification
from database import task_mapping as ctx, task_models as m

SESSION_SECONDS = 600
AUTO_SECONDS = 60
AUTO_ATTEMPTS = 2
MAX_MESSAGE = 4 * 1024 * 1024
KEYS = {"Enter", "Tab", "Shift+Tab", "Backspace", "Delete", "Escape", "Space",
        "ArrowLeft", "ArrowRight", "ArrowUp", "ArrowDown", "Control+A"}


class VerificationClosed(PlatformAccessError):
    """Manual verification ended while preserving the task checkpoint."""

    def __init__(self):
        super().__init__("Verification session ended")


class BrowserControlConflict(ValueError):
    def __init__(self, message, *, code, control_version):
        super().__init__(message)
        self.detail = {"code": code, "message": message, "control_version": control_version}


class VerificationEnded(ValueError):
    """The current operator can no longer access this verification session."""


class BrowserCommand(BaseModel):
    model_config = ConfigDict(extra="forbid")
    session_id: UUID
    controller_id: UUID
    action: Literal["attach", "takeover", "manual", "detach", "frame", "pointer", "wheel", "key", "text", "refresh", "continue", "check", "close"]
    control_version: int = Field(default=0, ge=0)
    sequence: int = Field(default=0, ge=0)
    event: Literal["down", "move", "up"] = "move"
    x: float = Field(default=0, ge=0, lt=1280, allow_inf_nan=False)
    y: float = Field(default=0, ge=0, lt=800, allow_inf_nan=False)
    delta: float = Field(default=0, ge=-1200, le=1200, allow_inf_nan=False)
    key: str = Field(default="", max_length=30)
    text: str = Field(default="", max_length=256)


def socket_path(token):
    return Path(os.getenv("MEDIACRAWLER_TASK_QR_DIR", "browser_data/login-qr")).absolute() / f"{UUID(token)}.browser.sock"


LIVE_PHASES = ("ready", "auto_solving", "awaiting_human", "awaiting_access", "checking")


async def verification_state(phase, *, session_id=None, message=None, **details):
    """Persist public state without browser contents, input, cookies or lease tokens."""
    async with ctx.ownership() as (db, task, shard):
        row = await db.scalar(select(m.CrawlerCheckpoint).where(
            m.CrawlerCheckpoint.shard_id == shard.shard_id,
            m.CrawlerCheckpoint.scope == ctx.scope_key("verification", ""),
        ))
        previous = json.loads(row.payload_json) if row else {}
        state = {
            **previous,
            **details,
            "session_id": session_id or previous.get("session_id") or str(uuid4()),
            "phase": phase,
            "requested": phase in ("queued", *LIVE_PHASES),
            "message": message,
        }
        if not row:
            row = m.CrawlerCheckpoint(task_id=task.task_id, shard_id=shard.shard_id,
                                      scope=ctx.scope_key("verification", ""), boundary="verification")
            db.add(row)
        task.checkpoint_version += 1
        shard.last_progress_at = utcnow()
        row.version, row.payload_json = task.checkpoint_version, json.dumps(state, ensure_ascii=False)
        if phase in LIVE_PHASES and state.get('event_id'):
            from .collection_diagnostics import record_incident
            await record_incident(db, task, 'verification', state.get('risk_event_id') or state['event_id'],
                                  '平台安全验证')
        shard.status = "awaiting_login" if phase in LIVE_PHASES else "running"
        await get_task_repository().aggregate(db, task)
        task.last_error = shard.last_error = message if phase in ("ready", "awaiting_human", "awaiting_access", "closed", "expired", "cooling_down") else None
        report(db, task, message or {
            "ready": "浏览器验证窗口已就绪，等待人工操作",
            "checking": "人工操作已提交，继续校验平台访问并恢复断点",
            "closed": "人工验证窗口已关闭，已保留断点",
        }.get(phase, phase), "verification", shard=shard.shard_id, details={
            key: state.get(key) for key in ("event_id", "risk_event_id", "phase", "attempts", "operation", "last_result", "outcome")
        })
        return state


async def verification_snapshot(repo, task_id, shard_id):
    """Read the lease and its verification checkpoint together, also on the frame path."""
    task, shard, marker = m.CrawlerTask, m.CrawlerTaskShard, m.CrawlerCheckpoint
    async with repo.sessions() as db:
        query = (
            select(task.name, task.control_requested, shard.lease_token,
                   shard.heartbeat_at, shard.account_id, marker.payload_json)
            .select_from(shard)
            .join(task, task.task_id == shard.task_id)
            .outerjoin(marker, (marker.shard_id == shard.shard_id) & (marker.scope == ctx.scope_key("verification", "")))
            .where(task.task_id == task_id, shard.shard_id == shard_id)
        )
        row = (await db.execute(query)).one_or_none()
    if row is None:
        raise KeyError(task_id)
    return row, json.loads(row.payload_json or "{}")


def session_live(row, state):
    return (not row.control_requested and bool(row.lease_token) and bool(row.heartbeat_at)
            and row.heartbeat_at >= utcnow() - timedelta(seconds=30) and state.get("phase") in LIVE_PHASES)


async def live_socket(repo, task_id, shard_id, session_id, *, link=None):
    row, state = await verification_snapshot(repo, task_id, shard_id)
    if not session_live(row, state) or state.get("session_id") != str(session_id):
        raise VerificationEnded("验证会话已结束或正在准备，请刷新任务状态")
    if link and not link.matches(row, state):
        raise VerificationEnded("验证链接已失效")
    return socket_path(row.lease_token)


async def check_stream_lease():
    """Read both fences in one snapshot without taking the scheduler's global write lock."""
    if not ctx.active():
        return
    task, shard = m.CrawlerTask, m.CrawlerTaskShard
    async with get_task_repository().sessions() as db:
        row = (await db.execute(
            select(task.control_requested).select_from(shard).join(task, task.task_id == shard.task_id)
            .where(shard.lease_token == os.environ["MEDIACRAWLER_LEASE"])
        )).one_or_none()
    if row is None:
        raise ctx.BoundaryExit("lost")
    if row.control_requested:
        raise ctx.BoundaryExit("controlled")


async def browser_command(repo, task_id, shard_id, command, *, link=None):
    path = await live_socket(repo, task_id, shard_id, command.session_id, link=link)
    try:
        async with asyncio.timeout(15):
            reader, writer = await asyncio.open_unix_connection(str(path), limit=MAX_MESSAGE)
            try:
                writer.write(command.model_dump_json().encode() + b"\n")
                await writer.drain()
                response = json.loads(await reader.readline())
            finally:
                writer.close()
                await writer.wait_closed()
    except (OSError, TimeoutError, ValueError) as exc:
        raise ValueError("浏览器连接暂时不可用，请稍后重试") from exc
    if not response.get("ok"):
        if conflict := response.get("conflict"):
            raise BrowserControlConflict(conflict["message"], code=conflict["code"],
                                         control_version=conflict["control_version"])
        raise ValueError(response.get("message", "浏览器操作未完成"))
    return response["data"]


class DragFrames:
    """Keep only the newest Chromium compositor frame while the operator drags."""

    def __init__(self):
        self.session = None
        self.image = None
        self.updated = 0.0
        self.changed = asyncio.Event()

    async def start(self, page):
        self.changed.clear()
        try:
            async with asyncio.timeout(0.5):
                session = await page.context.new_cdp_session(page)
                self.session = session

                async def receive(frame):
                    if self.session is not session:
                        return
                    self.image = frame["data"]
                    self.updated = time.monotonic()
                    self.changed.set()
                    with suppress(PlaywrightError):
                        await session.send("Page.screencastFrameAck", {"sessionId": frame["sessionId"]})

                session.on("Page.screencastFrame", receive)
                await session.send("Page.startScreencast", {"format": "jpeg", "quality": 80, "everyNthFrame": 1})
        except (PlaywrightError, TimeoutError, AttributeError, TypeError):
            # Other browser engines and unavailable compositor streams use normal screenshots.
            await self.stop()

    def latest(self):
        return self.image if time.monotonic() - self.updated < 0.25 else None

    async def next_image(self):
        if self.session is None:
            return None
        # When the display catches up, wait briefly for a new paint instead of repeatedly
        # sending the same cached JPEG from the worker. A static page still gets refreshed.
        with suppress(TimeoutError):
            await asyncio.wait_for(self.changed.wait(), timeout=0.075)
        self.changed.clear()
        return self.latest()

    async def stop(self):
        session, self.session = self.session, None
        self.image = None
        self.changed.set()
        if session:
            with suppress(PlaywrightError, TimeoutError):
                async with asyncio.timeout(0.5):
                    await session.detach()


class BrowserVerification:
    def __init__(self, page, check_access, *, timeout=SESSION_SECONDS, solver=None, auto_enabled=False, operation="采集请求", pc=None):
        self.pc = pc
        self.page, self.check_access, self.timeout = page, check_access, timeout
        self.session_id = str(uuid4())
        self.controller = None
        self.control_version = 0
        self.ever_attached = False
        self.last_seen = time.monotonic()
        self.last_sequence = 0
        self.pressed = False
        self.drag_frames = DragFrames()
        self.lock = asyncio.Lock()
        self.frame_lock = asyncio.Lock()
        self.finished = asyncio.Event()
        self.continued = False
        self.handlers = set()
        self.solver = None
        self.auto_enabled = False
        self.operation = operation
        self.phase = "queued"
        self.work = None
        self.manual_requested = False
        self.check_requested = asyncio.Event()
        self.result = None
        self.attempts = 0
        self.execution_version = 0
        self.manual_started = None
        self.manual_deadline = None

    async def state(self, phase, message, **details):
        self.phase = phase
        if phase in ("awaiting_human", "awaiting_access") and self.manual_started is None:
            self.manual_started = time.monotonic()
            self.manual_deadline = self.manual_deadline or utcnow() + timedelta(seconds=self.timeout)
            details["deadline"] = self.manual_deadline.isoformat()
        return await verification_state(phase, session_id=self.session_id, message=message,
            attempts=self.attempts, max_attempts=0, operation=self.operation,
            human_takeover=self.manual_requested, **details)

    async def cancel_work(self):
        self.execution_version += 1
        work, self.work = self.work, None
        if work and not work.done():
            work.cancel()
            await asyncio.gather(work, return_exceptions=True)
        await self.release_mouse()

    async def release_mouse(self):
        if self.pc:
            if self.pressed:
                self.pressed = False
                with suppress(PCError):
                    await self.pc.request('release', session=self.session_id)
            return
        try:
            if self.pressed:
                await self.page.mouse.up()
                self.pressed = False
        finally:
            await self.drag_frames.stop()

    async def handle(self, reader, writer):
        handler = asyncio.current_task()
        self.handlers.add(handler)
        try:
            async with asyncio.timeout(12):
                command = BrowserCommand.model_validate_json(await reader.readline())
                # A slow Chromium screenshot must not block mouse-up or keyboard events.
                lock = self.frame_lock if command.action == "frame" else self.lock
                async with lock:
                    data = await self.perform(command)
            response = {"ok": True, "data": data}
        except BrowserControlConflict as exc:
            response = {"ok": False, "conflict": exc.detail}
        except (ValueError, TimeoutError):
            response = {"ok": False, "message": "验证会话已结束或操作参数无效，请重新打开验证窗口"}
        except ctx.BoundaryExit:
            response = {"ok": False, "message": "任务已暂停、停止或由其他 Worker 接管"}
        except Exception:
            response = {"ok": False, "message": "浏览器操作未完成，请检查当前页面后重试"}
        try:
            writer.write(json.dumps(response).encode() + b"\n")
            await writer.drain()
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            finally:
                self.handlers.discard(handler)

    def require_session(self, command):
        if str(command.session_id) != self.session_id or self.finished.is_set():
            raise ValueError("expired")
        if self.manual_deadline and utcnow() >= self.manual_deadline:
            raise ValueError("expired")

    def require_controller(self, command):
        self.require_session(command)
        if self.controller != str(command.controller_id) or command.control_version != self.control_version:
            raise BrowserControlConflict("验证窗口已由其他页面接管，可以在此窗口重新接管",
                code="controller_replaced", control_version=self.control_version)

    async def perform(self, command):
        if command.action == "frame" or (command.action == "pointer" and command.event == "move"):
            await check_stream_lease()
        else:
            await ctx.boundary()
        controller = str(command.controller_id)
        if command.action in ("attach", "takeover"):
            self.require_session(command)
            if controller != self.controller:
                if command.action == "takeover":
                    if command.control_version != self.control_version:
                        raise BrowserControlConflict("验证窗口的控制页面已变化，请再次点击接管",
                            code="controller_busy", control_version=self.control_version)
                elif self.controller:
                    raise BrowserControlConflict("另一个页面正在操作此验证窗口，可以在此窗口接管",
                        code="controller_busy", control_version=self.control_version)
                if self.pressed and self.phase != "auto_solving":
                    await self.release_mouse()
                self.controller = controller
                self.control_version += 1
                self.last_sequence = 0
            self.ever_attached = True
            self.last_seen = time.monotonic()
            return {**VIEWPORT, "control_version": self.control_version}
        self.require_controller(command)
        self.last_seen = time.monotonic()
        if command.action == "detach":
            if self.pressed and self.phase != "auto_solving":
                await self.release_mouse()
            self.controller = None
            self.control_version += 1
            return {"accepted": True}
        if command.action == "frame":
            if self.pc:
                result = await self.pc.frame_channel.call('frame', session=self.session_id, command=command.model_dump(mode='json'))
                self.require_controller(command)
                if not result.get('image'):
                    raise ValueError('当前未显示验证题面，请检查并继续')
                return result
            latest = await self.drag_frames.next_image()
            self.require_controller(command)
            if latest:
                return {"image": latest, **VIEWPORT}
            image = await self.page.screenshot(type="jpeg", quality=90, scale="css", timeout=5000)
            self.require_controller(command)
            return {"image": self.drag_frames.latest() or base64.b64encode(image).decode(), **VIEWPORT}
        if command.sequence <= self.last_sequence:
            return {"accepted": True}
        self.last_sequence = command.sequence
        if command.action == "manual":
            await self.cancel_work()
            self.manual_requested = True
            await self.state("awaiting_human", "已转入人工操作，请完成当前页面验证", auto_exhausted=True)
            return {"accepted": True, "control_version": self.control_version}
        if command.action in ("continue", "check"):
            if self.check_requested.is_set() or self.work or self.phase == "checking":
                return {"accepted": True, "checking": True}
            if self.phase not in ("awaiting_human", "awaiting_access", "ready"):
                return {"accepted": False, "message": "当前会话无法复查"}
            self.check_requested.set()
            return {"accepted": True, "checking": True}
        if command.action == "close":
            await self.cancel_work()
            self.finished.set()
            return {"accepted": True}
        if self.phase in ("auto_solving", "checking"):
            return {"accepted": False, "message": "系统正在处理，请先人工接管"}
        if self.pc and command.action in ('pointer', 'wheel', 'key', 'text'):
            result = await self.pc.request('control', session=self.session_id, command=command.model_dump(mode='json'))
            if command.action == 'pointer' and command.event != 'move':
                self.pressed = command.event == 'down' and result.get('accepted', False)
            return result
        if command.action == "pointer":
            await self.page.mouse.move(command.x, command.y)
            if command.event == "down" and not self.pressed:
                await self.page.mouse.down()
                self.pressed = True
                await self.drag_frames.start(self.page)
            elif command.event == "up" and self.pressed:
                await self.release_mouse()
        elif command.action == "wheel":
            await self.page.mouse.wheel(0, command.delta)
        elif command.action == "key":
            if command.key not in KEYS:
                raise ValueError("key")
            await self.page.keyboard.press(command.key)
        elif command.action == "text":
            await self.page.keyboard.insert_text(command.text)
        elif command.action == "refresh":
            await self.navigate()
        return {"accepted": True}

    async def navigate(self, target_url=None):
        from api.services import account_risk
        from tools.request_guard import RequestGuard

        event = (await ctx.progress("verification")).get("risk_event_id")
        token = account_risk.reviewing_request.set(event)
        try:
            guard = RequestGuard()
            await guard.before_request(purpose="verification")
            if self.pc:
                response = await self.pc.request('refresh', session=self.session_id)
                await guard.check_auxiliary_status(response['status'], response['headers'])
                return
            if target_url:
                response = await self.page.goto(target_url, wait_until="domcontentloaded", timeout=20000)
            else:
                response = await self.page.reload(wait_until="domcontentloaded", timeout=8000)
            if response and response.status in (401, 403, 429, 502, 503, 504):
                await guard.check_auxiliary_status(response.status, response.headers)
            elif response:
                await guard.received()
        finally:
            account_risk.reviewing_request.reset(token)

    async def check(self, mode="manual"):
        from media_platform.xhs.exception import VerificationRequiredError, AuthenticationError
        from media_platform.xhs.request_guard import verification_succeeded

        await self.state("checking", "正在检查原采集请求", checked_at=utcnow().isoformat() + "Z")
        try:
            remaining = (self.manual_deadline - utcnow()).total_seconds() if self.manual_deadline else self.timeout
            if remaining <= 0:
                raise VerificationClosed()
            token = manual_confirmation.set(True)
            try:
                async with asyncio.timeout(remaining):
                    result = await self.check_access()
            finally:
                manual_confirmation.reset(token)
            if result is False:
                raise AuthenticationError("Login required", status_code=401)
            if not confirmed_response(result):
                raise ValueError("无法确认原请求成功")
        except PCError:
            raise
        except VerificationRequiredError:
            if self.solver and await self.solver.signature() == "absent":
                await self.state("awaiting_access", "采集接口仍受限，请核对账号状态，处理后点击检查并继续", last_result="challenge_not_visible")
            else:
                await self.state("awaiting_human", "原请求仍需验证，请完成当前页面验证", last_result="challenge")
            return False
        except AuthenticationError:
            await self.state("awaiting_human", "登录会话已失效，请在当前浏览器完成登录", last_result="login_required")
            return False
        except PlatformAccessError:
            await self.state("awaiting_access", "原请求仍受平台限制，请核对账号通知后再次检查", last_result="access_restricted")
            return False
        except (TimeoutError, OSError, httpx.TransportError):
            await self.state("awaiting_access", "访问检查超时，请确认网络后点击检查并继续", last_result="network_error")
            return False
        except Exception:
            await self.state("awaiting_access", "原请求未返回有效业务结果，请核对平台状态后再次检查", last_result="invalid_response")
            return False
        self.result = result
        self.continued = True
        await verification_succeeded()
        await self.state("verified", "原采集请求已恢复，正在继续原任务", requested=False,
            last_result="success", verified_at=utcnow().isoformat(),
            outcome=mode)
        self.finished.set()
        return True

    async def challenge_visible(self):
        """Observe a displayed challenge without interpreting or operating it."""
        try:
            return await self.page.locator(
                "#captcha-verify-image:visible, iframe[src*='captcha']:visible, "
                "[class*='captcha']:visible, [id*='captcha']:visible"
            ).first.is_visible()
        except Exception:
            return False

    async def run(self, target_url, message=None):
        path = socket_path(os.environ["MEDIACRAWLER_LEASE"])
        pending = await ctx.progress("verification")
        unfinished = pending.get("phase") != "verified" and pending.get("event_id")
        if pending.get("requested") and pending.get("session_id"):
            self.session_id = pending["session_id"]
        self.attempts = int(pending.get("attempts", 0)) if unfinished else 0
        self.manual_requested = bool(pending.get("human_takeover")) if unfinished else False
        event_id = pending.get("event_id") if unfinished else str(uuid4())
        if unfinished and pending.get("deadline"):
            self.manual_deadline = datetime.fromisoformat(pending["deadline"])
            if self.manual_deadline.tzinfo:
                self.manual_deadline = self.manual_deadline.astimezone(timezone.utc).replace(tzinfo=None)
        if unfinished and (pending.get("phase") in ("expired", "closed") or
                           self.manual_deadline and self.manual_deadline <= utcnow()):
            await self.state("expired", "验证会话已结束，任务已暂停并保留断点", auto_exhausted=True)
            raise VerificationClosed()
        self.manual_deadline = self.manual_deadline or utcnow() + timedelta(seconds=self.timeout)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            async with asyncio.timeout((self.manual_deadline - utcnow()).total_seconds()):
                if self.pc:
                    remote = await self.pc.request('review_start', session=self.session_id,
                                                   seconds=(self.manual_deadline - utcnow()).total_seconds())
                else:
                    await self.page.set_viewport_size(VIEWPORT)
                if target_url and not self.pc:
                    await self.navigate(target_url)
        except TimeoutError:
            await self.state("expired", "准备验证窗口已超时，任务已暂停并保留断点",
                             event_id=event_id, deadline=self.manual_deadline.isoformat())
            raise VerificationClosed() from None
        except (OSError, PlaywrightTimeoutError):
            # A navigation failure can leave a page the operator can still inspect.
            pass
        path.unlink(missing_ok=True)
        server = await asyncio.start_unix_server(self.handle, path=str(path), limit=32768)
        os.chmod(path, 0o600)
        notice = None
        try:
            if self.pc:
                await self.pc.start_frames()
            visible = remote['visible'] if self.pc else await self.challenge_visible()
            initial_phase = "awaiting_human" if visible else "awaiting_access"
            await self.state(initial_phase,
                message or "请在当前浏览器完成验证，未显示题面时请核对账号通知后检查原请求",
                event_id=event_id, auto_exhausted=True,
                first_seen_at=pending.get("first_seen_at") if unfinished and pending.get("first_seen_at") else utcnow().isoformat() + "Z",
                deadline=self.manual_deadline.isoformat() if self.manual_deadline else None,
                last_result=None, outcome=None, verified_at=None, challenge_type="unknown")
            notice = asyncio.create_task(notify_verification(event_id, self.session_id))
            self.work = None
            started = time.monotonic()
            while not self.finished.is_set():
                await ctx.boundary()
                if self.pc and (self.pc.channel.failed or self.pc.channel.ws.close_code is not None):
                    raise PCError()
                if self.work and self.work.done():
                    await self.work
                    self.work = None
                    if self.pressed:
                        await self.release_mouse()
                if self.finished.is_set():
                    break
                if ((self.manual_deadline and utcnow() >= self.manual_deadline) or
                        time.monotonic() - (self.manual_started or started) >= self.timeout):
                    break
                if self.work is None and not self.pressed and self.check_requested.is_set():
                    self.check_requested.clear()
                    self.work = asyncio.create_task(self.check(mode="manual"))
                try:
                    await asyncio.wait_for(self.finished.wait(), 0.5)
                except TimeoutError:
                    pass
            if not self.continued:
                await self.cancel_work()
                await self.state("closed" if self.finished.is_set() else "expired",
                    "验证会话已结束，任务已暂停并保留断点", auto_exhausted=True)
                raise VerificationClosed()
            return self.result
        except Exception as exc:
            from media_platform.xhs.request_guard import AccountCoolingDown, AccountRateLimitExhausted
            if isinstance(exc, (AccountCoolingDown, AccountRateLimitExhausted)):
                await self.state("cooling_down", "账号请求受限，等待冷却后继续", auto_exhausted=True)
            raise
        finally:
            self.finished.set()
            if notice is not None:
                notice.cancel()
                await asyncio.gather(notice, return_exceptions=True)
            await self.cancel_work()
            if self.pc:
                await self.pc.close_frames()
                with suppress(PCError):
                    await self.pc.request('review_stop', session=self.session_id)
            server.close()
            await server.wait_closed()
            handlers = list(self.handlers)
            if handlers:
                _, pending = await asyncio.wait(handlers, timeout=1)
                for handler in pending:
                    handler.cancel()
                await asyncio.gather(*handlers, return_exceptions=True)
            path.unlink(missing_ok=True)
            if self.pressed:
                try:
                    await self.release_mouse()
                except Exception:
                    pass
