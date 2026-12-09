"""Task-fenced manual browser control over the existing shared Unix socket volume."""

import asyncio
import base64
import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
import httpx
from tools.platform_errors import PlatformAccessError

from api.services.task_store import get_task_repository, report, utcnow
from database import task_mapping as ctx, task_models as m

VIEWPORT = {"width": 1280, "height": 800}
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
        row.version, row.payload_json = task.checkpoint_version, json.dumps(state, ensure_ascii=False)
        shard.status = "awaiting_login" if phase in LIVE_PHASES else "running"
        await get_task_repository().aggregate(db, task)
        task.last_error = shard.last_error = message if phase in ("ready", "awaiting_human", "awaiting_access", "closed", "expired", "cooling_down") else None
        report(db, task, message or {
            "ready": "浏览器验证窗口已就绪，等待人工操作",
            "checking": "人工操作已提交，继续校验平台访问并恢复断点",
            "closed": "人工验证窗口已关闭，已保留断点",
        }.get(phase, phase), "verification", shard=shard.shard_id, details={
            key: state.get(key) for key in ("event_id", "phase", "attempts", "operation", "last_result", "outcome")
        })
        return state


async def live_socket(repo, task_id, shard_id, session_id):
    async with repo.sessions() as db:
        task = await db.get(m.CrawlerTask, task_id)
        shard = await db.get(m.CrawlerTaskShard, shard_id)
        if not task or not shard or shard.task_id != task_id:
            raise KeyError(task_id)
        marker = await db.scalar(select(m.CrawlerCheckpoint).where(
            m.CrawlerCheckpoint.shard_id == shard_id,
            m.CrawlerCheckpoint.scope == ctx.scope_key("verification", ""),
        ))
        state = json.loads(marker.payload_json) if marker else {}
        if (task.control_requested or not shard.lease_token or not shard.heartbeat_at
                or shard.heartbeat_at < utcnow() - timedelta(seconds=30)
                or state.get("phase") not in LIVE_PHASES or state.get("session_id") != str(session_id)):
            raise ValueError("验证会话已结束或正在准备，请刷新任务状态")
        return socket_path(shard.lease_token)


async def browser_command(repo, task_id, shard_id, command):
    path = await live_socket(repo, task_id, shard_id, command.session_id)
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


class BrowserVerification:
    def __init__(self, page, check_access, *, timeout=SESSION_SECONDS, solver=None, auto_enabled=False, operation="采集请求"):
        self.page, self.check_access, self.timeout = page, check_access, timeout
        self.session_id = str(uuid4())
        self.controller = None
        self.control_version = 0
        self.ever_attached = False
        self.last_seen = time.monotonic()
        self.last_sequence = 0
        self.pressed = False
        self.lock = asyncio.Lock()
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
        self.last_check = 0.0
        self.auto_checks = 0
        self.last_input = 0.0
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
        if self.pressed:
            await self.page.mouse.up()
            self.pressed = False

    async def handle(self, reader, writer):
        handler = asyncio.current_task()
        self.handlers.add(handler)
        try:
            async with asyncio.timeout(12):
                command = BrowserCommand.model_validate_json(await reader.readline())
                async with self.lock:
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

    async def perform(self, command):
        await ctx.boundary()
        if str(command.session_id) != self.session_id or self.finished.is_set():
            raise ValueError("expired")
        controller = str(command.controller_id)
        if command.action in ("attach", "takeover"):
            if controller != self.controller:
                if command.action == "takeover":
                    if command.control_version != self.control_version:
                        raise BrowserControlConflict("验证窗口的控制页面已变化，请再次点击接管",
                            code="controller_busy", control_version=self.control_version)
                elif self.controller:
                    raise BrowserControlConflict("另一个页面正在操作此验证窗口，可以在此窗口接管",
                        code="controller_busy", control_version=self.control_version)
                if self.pressed and self.phase != "auto_solving":
                    await self.page.mouse.up()
                    self.pressed = False
                self.controller = controller
                self.control_version += 1
                self.last_sequence = 0
            self.ever_attached = True
            self.last_seen = time.monotonic()
            return {**VIEWPORT, "control_version": self.control_version}
        if self.controller != controller or command.control_version != self.control_version:
            raise BrowserControlConflict("验证窗口已由其他页面接管，可以在此窗口重新接管",
                code="controller_replaced", control_version=self.control_version)
        self.last_seen = time.monotonic()
        if command.action == "detach":
            if self.pressed and self.phase != "auto_solving":
                await self.page.mouse.up()
                self.pressed = False
            self.controller = None
            self.control_version += 1
            return {"accepted": True}
        if command.action == "frame":
            image = await self.page.screenshot(type="jpeg", quality=75, timeout=5000)
            return {"image": base64.b64encode(image).decode(), **VIEWPORT}
        if command.sequence <= self.last_sequence:
            return {"accepted": True}
        self.last_sequence = command.sequence
        if command.action == "manual":
            await self.cancel_work()
            self.manual_requested = True
            await self.state("awaiting_human", "已转入人工操作，请完成当前页面验证", auto_exhausted=True)
            return {"accepted": True, "control_version": self.control_version}
        if command.action in ("continue", "check"):
            if self.phase == "auto_solving":
                return {"accepted": False, "message": "系统正在处理，可点击立即人工接管"}
            self.check_requested.set()
            return {"accepted": True, "checking": True}
        if command.action == "close":
            await self.cancel_work()
            self.finished.set()
            return {"accepted": True}
        if self.phase in ("auto_solving", "checking"):
            return {"accepted": False, "message": "系统正在处理，请先人工接管"}
        self.last_input = time.monotonic()
        if command.action == "pointer":
            await self.page.mouse.move(command.x, command.y)
            if command.event == "down" and not self.pressed:
                await self.page.mouse.down()
                self.pressed = True
            elif command.event == "up" and self.pressed:
                await self.page.mouse.up()
                self.pressed = False
        elif command.action == "wheel":
            await self.page.mouse.wheel(0, command.delta)
        elif command.action == "key":
            if command.key not in KEYS:
                raise ValueError("key")
            await self.page.keyboard.press(command.key)
        elif command.action == "text":
            await self.page.keyboard.insert_text(command.text)
        elif command.action == "refresh":
            await self.page.reload(wait_until="domcontentloaded", timeout=8000)
        return {"accepted": True}

    async def check(self, mode="manual"):
        from media_platform.xhs.exception import VerificationRequiredError, AuthenticationError
        from media_platform.xhs.request_guard import verification_succeeded

        await self.state("checking", "正在检查原采集请求", checked_at=utcnow().isoformat() + "Z")
        self.last_check = time.monotonic()
        try:
            async with asyncio.timeout(15):
                result = await self.check_access()
            if result is False or result is None:
                raise AuthenticationError("Login required", status_code=401)
        except VerificationRequiredError:
            if self.solver and await self.solver.signature() == "absent":
                await self.state("awaiting_access", "采集接口仍受限，页面未显示验证题。请核对小红书账号状态，处理后点击检查并继续", last_result="challenge_not_visible")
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
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        await self.page.set_viewport_size(VIEWPORT)
        try:
            if target_url:
                await self.page.goto(target_url, wait_until="domcontentloaded", timeout=20000)
        except Exception:
            # The browser may show a platform error or verification page after navigation.
            pass
        path.unlink(missing_ok=True)
        server = await asyncio.start_unix_server(self.handle, path=str(path), limit=32768)
        os.chmod(path, 0o600)
        try:
            visible = await self.challenge_visible()
            initial_phase = "awaiting_human" if visible else "awaiting_access"
            await self.state(initial_phase,
                message or "请在当前浏览器完成验证，未显示题面时请核对账号通知后检查原请求",
                event_id=event_id, auto_exhausted=True,
                first_seen_at=pending.get("first_seen_at") if unfinished and pending.get("first_seen_at") else utcnow().isoformat() + "Z",
                deadline=self.manual_deadline.isoformat() if self.manual_deadline else None,
                last_result=None, outcome=None, verified_at=None, challenge_type="unknown")
            self.work = None
            started = time.monotonic()
            previously_visible = visible
            observed_input = 0.0
            while not self.finished.is_set():
                await ctx.boundary()
                if self.work and self.work.done():
                    await self.work
                    self.work = None
                    if self.pressed:
                        await self.page.mouse.up()
                        self.pressed = False
                if self.finished.is_set():
                    break
                if ((self.manual_deadline and utcnow() >= self.manual_deadline) or
                        time.monotonic() - (self.manual_started or started) >= self.timeout):
                    break
                if self.work is None and not self.pressed:
                    visible = await self.challenge_visible()
                    input_done = self.last_input > observed_input and time.monotonic() - self.last_input > 2
                    due = time.monotonic() - self.last_check >= 30
                    # Only a visible challenge completing or human input can trigger a replay.
                    # An absent challenge and elapsed time provide no evidence of recovery.
                    challenge_cleared = previously_visible and not visible
                    automatic_check = self.auto_checks < 3 and (challenge_cleared or input_done)
                    if self.check_requested.is_set() or (due and automatic_check):
                        if not self.check_requested.is_set():
                            self.auto_checks += 1
                        self.check_requested.clear()
                        observed_input = self.last_input
                        self.work = asyncio.create_task(self.check(mode="manual"))
                    previously_visible = visible
                try:
                    await asyncio.wait_for(self.finished.wait(), 0.5)
                except TimeoutError:
                    pass
            if not self.continued:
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
            await self.cancel_work()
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
                    await self.page.mouse.up()
                except Exception:
                    pass
