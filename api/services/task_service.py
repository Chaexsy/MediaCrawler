"""Worker supervisor and process-independent task service."""

import asyncio
import os
import re
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

from sqlalchemy import select
from database import task_models as m
from .task_store import get_task_repository


def qr_path(token):
    return (
        Path(os.getenv("MEDIACRAWLER_TASK_QR_DIR", "browser_data/login-qr")).absolute()
        / f"{token}.png"
    )


async def find_qr(repo, *, task_id=None, account_id=None, shard_id=None):
    async with repo.sessions() as db:
        query = select(m.CrawlerTaskShard).where(
            m.CrawlerTaskShard.lease_token.is_not(None),
            m.CrawlerTaskShard.status.in_(["running", "awaiting_login"]),
        )
        if task_id:
            query = query.where(m.CrawlerTaskShard.task_id == task_id)
        if account_id:
            query = query.where(m.CrawlerTaskShard.account_id == account_id)
        if shard_id:
            query = query.where(m.CrawlerTaskShard.shard_id == shard_id)
        for shard in await db.scalars(query):
            path = qr_path(shard.lease_token)
            if path.is_file():
                return path
    return None


def record_health():
    if os.getenv("MEDIACRAWLER_TASK_ROLE") in ("worker", "scheduler"):
        Path("/tmp/mediacrawler-heartbeat").touch()


def end_group(process, force=False):
    try:
        if os.name == "posix":
            os.killpg(process.pid, signal.SIGKILL if force else signal.SIGTERM)
        elif force:
            subprocess.run(
                ["taskkill", "/T", "/F", "/PID", str(process.pid)], capture_output=True
            )
        else:
            process.send_signal(signal.CTRL_BREAK_EVENT)
    except (ProcessLookupError, PermissionError):
        pass


class TaskService:
    def __init__(self, repo=None):
        self.repo = repo or get_task_repository()
        self.worker_id = (
            socket.gethostname()
            if os.getenv("MEDIACRAWLER_TASK_ROLE")
            else socket.gethostname() + "-" + str(os.getpid())
        )
        self.background = []

    async def startup(self):
        await self.repo.ensure_schema()
        if os.getenv("MEDIACRAWLER_INLINE_WORKER", "true") == "true" and not self.background:
            self.background = [
                asyncio.create_task(self.run_worker_loop()),
                asyncio.create_task(self.scheduler()),
            ]

    async def shutdown(self):
        for handle in self.background:
            handle.cancel()
        await asyncio.gather(*self.background, return_exceptions=True)
        self.background = []
        await self.repo.close()

    def configuration(self, request):
        cfg = request.model_dump(mode="json")
        cfg.pop("expected_fingerprint", None)
        cfg["targets"] = (
            cfg["targets"]
            or {
                "search": cfg["keywords"],
                "detail": cfg["specified_ids"],
                "creator": cfg["creator_ids"],
            }[cfg["crawler_type"]]
        )
        if cfg["save_option"] in ("db", "sqlite") and cfg["save_option"] != (
            "sqlite" if self.repo.sqlite else "db"
        ):
            raise ValueError("请选择当前环境的数据库存储方式")
        cfg["comment_limit"] = cfg["comment_limit"] or 10
        return cfg

    async def create(self, request):
        cfg = self.configuration(request)
        return await self.repo.create(cfg)

    async def update(self, task_id, request):
        return await self.repo.create(
            self.configuration(request),
            update_task_id=task_id,
            expected_fingerprint=request.expected_fingerprint,
        )

    async def scheduler(self):
        await self.repo.ensure_schema()
        while True:
            await self.repo.tick("scheduler-" + self.worker_id, "scheduler")
            await self.repo.reap_expired(
                int(os.getenv("MEDIACRAWLER_HEARTBEAT_TIMEOUT_SECONDS", "30"))
            )
            await self.repo.enqueue_scheduled()
            from .task_deletion import cleanup_artifacts

            await cleanup_artifacts(self.repo)
            record_health()
            directory = qr_path("unused").parent
            for path in directory.glob("*.png"):
                try:
                    if time.time() - path.stat().st_mtime > 900:
                        path.unlink(missing_ok=True)
                except FileNotFoundError:
                    pass
            await asyncio.sleep(5)

    async def run_worker_loop(self):
        await self.repo.ensure_schema()
        from tools.browser_environment import diagnose
        record_health()
        await self.repo.register_worker(self.worker_id, socket.gethostname(), os.getpid())
        try:
            environment = await asyncio.wait_for(diagnose(), 20)
        except TimeoutError:
            environment = {"error": "diagnostic_timeout", "checks": {"browser_start": False}}
        await self.repo.register_worker(self.worker_id, socket.gethostname(), os.getpid(), environment)
        record_health()
        while True:
            await self.repo.tick(self.worker_id, "worker")
            record_health()
            shard = await self.repo.claim_shard(self.worker_id)
            if shard:
                await self.execute(shard)
            else:
                await asyncio.sleep(1)

    async def execute(self, shard):
        token = shard["lease_token"]
        path = qr_path(token)
        process = None
        reader = None
        diagnostic = []
        outcome, message = "interrupted", "Worker 已退出"
        try:
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            env = {
                **os.environ,
                "MEDIACRAWLER_LEASE": token,
                "MEDIACRAWLER_QR_CODE_PATH": str(path),
                "PYTHONIOENCODING": "utf-8",
                "PYTHONUNBUFFERED": "1",
            }
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "api.services.task_child",
                env=env,
                start_new_session=os.name == "posix",
                creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                limit=4 * 1024 * 1024,
            )

            async def drain():
                pending = b""
                while chunk := await process.stdout.read(65536):
                    lines = (pending + chunk).split(b"\n")
                    pending = lines.pop()[-1024:]
                    for raw in lines:
                        line = raw.decode("utf-8", "replace").strip()
                        if re.fullmatch(r"TASK_ERROR [\w]+ [\w.]+ \d+", line):
                            diagnostic[:] = [line.removeprefix("TASK_ERROR ")]

            reader = asyncio.create_task(drain())
            control = ""
            deadline = None
            while process.returncode is None:
                control = await self.repo.tick(self.worker_id, "worker", token) or ""
                record_health()
                if control:
                    deadline = deadline or (time.monotonic() + 10)
                    if control in ("lost", "proxy_expired") or time.monotonic() >= deadline:
                        end_group(process)
                        try:
                            await asyncio.wait_for(process.wait(), 3)
                        except asyncio.TimeoutError:
                            end_group(process, True)
                        break
                try:
                    await asyncio.wait_for(process.wait(), 1 if control else 5)
                except asyncio.TimeoutError:
                    pass
            code = await process.wait()
            if os.name == "posix":
                end_group(process, True)
            await asyncio.wait_for(reader, 5)
            outcome, message = {
                0: ("completed", None),
                21: ("awaiting_login", "平台登录校验未通过，请重新扫码并在手机上确认登录"),
                22: ("proxy_error", "代理连接失败"),
                23: ("interrupted", None),
                24: ("account_unavailable", "账号浏览器目录被占用，请检查该账号"),
                25: (
                    "awaiting_login",
                    "小红书提示当前网络存在风险（300012），请人工检查平台提示",
                ),
                26: ("awaiting_login", "扫码窗口超时，请重新验证账号并在手机确认登录"),
                27: ("awaiting_login", "平台未返回二维码，请在账号中心重新验证"),
                28: ("failed", "小红书限制了当前账号或网络的访问，请检查平台提示，处理后点击重试"),
                29: ("failed", "小红书要求安全验证（HTTP 461）。请在触发验证的小红书官方网页完成验证后点击重试"),
                30: ("failed", "小红书要求安全验证（HTTP 471）。请在触发验证的小红书官方网页完成验证后点击重试"),
                31: ("failed", "小红书限制了请求频率（HTTP 429），请稍后点击重试"),
                32: ("paused", "验证会话已结束，任务已暂停并保留断点"),
                33: ("paused", "平台限制请求频率，任务已暂停，请在账号中心检查后继续"),
                34: ("paused", "账号连续限频，自动重试预算已用完，请稍后继续"),
                35: ("failed", "新账号未能获取目标的会话访问信息，请使用该账号获取有效分享链接后更新未完成目标"),
                -15: ("interrupted", "子进程被终止"),
                -9: ("interrupted", "子进程意外退出"),
            }.get(code, ("failed", "采集失败 " + (diagnostic[0] if diagnostic else f"退出码 {code}")))
            if control == "proxy_expired":
                outcome, message = "proxy_expired", "代理租约到期或健康检查失败"
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            outcome, message = "failed", "Worker 执行失败 " + type(exc).__name__
        finally:
            if process and process.returncode is None:
                end_group(process, True)
                await process.wait()
            if reader and not reader.done():
                reader.cancel()
            path.unlink(missing_ok=True)
            from .browser_verification import socket_path

            socket_path(token).unlink(missing_ok=True)
            await self.repo.finish(token, outcome, message)


_service = None


def get_task_service():
    global _service
    if _service is None:
        _service = TaskService()
    return _service
