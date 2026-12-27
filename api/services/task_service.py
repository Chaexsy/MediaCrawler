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
from .task_errors import GENERIC_RESPONSE_ERROR, INTERFACES, is_public_diagnostic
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
        if "expected_fingerprint" in cfg:
            for key in ("request_budget", "authorization_until", "comment_per_post", "comment_per_round", "savings_mode",
                        "refresh_budget", "schedule_interval_minutes", "request_interval", "exclude_irrelevant", "enable_metadata"):
                if key not in request.model_fields_set:
                    cfg.pop(key, None)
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
        from .bird_governance import run_periodically
        from . import douyin_pc, intake_review

        jobs = [asyncio.create_task(run_periodically(self.repo)), asyncio.create_task(intake_review.run(self.repo))]
        if os.getenv('GLIMMER_WORKBUDDY_PC_DIR'):
            from .workbuddy_sync import monitor
            jobs.append(asyncio.create_task(monitor(self.repo)))
        if douyin_pc.managed('dy'):
            jobs.append(asyncio.create_task(douyin_pc.monitor(self.repo)))
        try:
            await self.schedule_tasks()
        finally:
            for job in jobs:
                job.cancel()
            await asyncio.gather(*jobs, return_exceptions=True)

    async def schedule_tasks(self):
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
        from .task_notice import deliver_notices

        async with asyncio.TaskGroup() as group:
            group.create_task(deliver_notices(self.repo))
            if os.getenv('GLIMMER_WORKBUDDY_PC_DIR'):
                from .workbuddy_sync import consume
                group.create_task(consume(self.repo))
            await self.collect_shards()

    async def collect_shards(self):
        from .account_lifecycle import process_cleanup
        from tools.browser_environment import browser_ready, diagnose
        record_health()
        await self.repo.register_worker(self.worker_id, socket.gethostname(), os.getpid(),
                                        {"checks": {"browser_start": False}, "error": "checking"})
        recheck_at = 0
        while True:
            await self.repo.tick(self.worker_id, "worker")
            record_health()
            if time.monotonic() >= recheck_at:
                try:
                    environment = await asyncio.wait_for(diagnose(), 20)
                except Exception as exc:
                    environment = {"error": type(exc).__name__, "checks": {"browser_start": False}}
                await self.repo.update_worker_environment(self.worker_id, environment)
                recheck_at = time.monotonic() + (3600 if browser_ready(environment) else 60)
                record_health()
            if await process_cleanup(self.repo):
                continue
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
        diagnostic = None
        operation = None
        response_error = None
        code = None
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
                nonlocal diagnostic, operation, response_error
                pending = b""
                while chunk := await process.stdout.read(65536):
                    lines = (pending + chunk).split(b"\n")
                    pending = lines.pop()[-1024:]
                    for raw in lines:
                        line = raw.decode("utf-8", "replace").strip()
                        if line.startswith("TASK_CONTEXT "):
                            category, _, reason = line.removeprefix("TASK_CONTEXT ").partition(" ")
                            operation = category if category in INTERFACES else None
                            response_error = reason if is_public_diagnostic(reason) else None
                        elif re.fullmatch(r"TASK_ERROR [\w]+ [\w.]+ \d+", line):
                            diagnostic = line.removeprefix("TASK_ERROR ")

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
                28: ("failed", "平台限制了访问，请检查平台提示与账号风险记录"),
                29: ("failed", "平台要求安全验证（HTTP 461），请检查账号风险记录"),
                30: ("failed", "平台要求安全验证（HTTP 471），请检查账号风险记录"),
                31: ("failed", "平台限制了请求频率（HTTP 429），请检查账号风险记录"),
                32: ("paused", "验证会话已结束，任务已暂停并保留断点"),
                33: ("paused", "平台限制请求频率，任务已暂停，请在账号中心检查后继续"),
                34: ("paused", "账号连续限频，自动重试预算已用完，请稍后继续"),
                35: ("failed", "新账号未能获取目标的会话访问信息，请使用该账号获取有效分享链接后更新未完成目标"),
                36: ("service_wait", "平台暂时不可用，已按服务端要求延后执行"),
                37: ("paused", "本轮请求预算已用完，请调整预算后继续或手动启动新一轮"),
                38: ("paused", "请求超出任务授权范围或授权已到期，请核对账号及任务配置"),
                39: ("failed", response_error or GENERIC_RESPONSE_ERROR),
                40: ("paused", "平台连续返回重复内容或分页游标未推进，已暂停并保留断点"),
                41: ("risk_wait", "等待同一任务的风险事件处理完成"),
                42: ("paused", "来源今日共享请求预算已用完，北京时间次日零点后可手动继续"),
                43: ("failed", "原始响应归档失败，请检查存储后重试"),
                44: ("failed", response_error or "平台网络或服务请求失败，已保留最后成功断点"),
                45: ("paused", "图片存储空间不足"),
                46: ("paused", "MinIO 图片上传或校验失败，请检查存储服务后继续，已保存图片进度"),
                47: ("paused", "图片下载重试失败，已保存图片进度，请检查网络后继续"),
                48: ("paused", "账号今日请求额度已用完，北京时间次日零点后可手动继续"),
                49: ("paused", "抖音本地 PC 通道中断，已保留断点，请检查连接后手动继续"),
                50: ("paused", "本地代理异常，请检查 Mihomo HTTP 7890"),
                51: ("paused", "本地 Chromium 环境不可用，请检查浏览器安装和窗口状态"),
                -15: ("interrupted", "子进程被终止"),
                -9: ("interrupted", "子进程意外退出"),
            }.get(code, ("failed", "采集失败 " + (diagnostic or f"退出码 {code}")))
            if code == 45:
                from .media_store import disk_warning

                message = disk_warning()
            operation = {45: "disk", 46: "storage", 47: "media"}.get(code, operation)
            if control == "proxy_expired":
                code, outcome, message = 22, "proxy_expired", "代理租约到期或健康检查失败"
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
            error_code = {
                21: "login_expired", 22: "proxy", 24: "profile_busy", 25: "access_check",
                26: "login_timeout", 27: "login_unavailable", 28: "access_check", 29: "verification",
                30: "verification", 31: "rate_limited", 32: "verification", 33: "rate_limited",
                34: "rate_limited", 35: "target_unavailable", 36: "service_wait", 37: "task_budget",
                38: "authorization", 39: "business_response", 40: "pagination_stalled",
                41: "risk_wait", 42: "source_budget", 43: "archive", 44: "transport",
                45: "media_disk", 46: "media_storage", 47: "media_fetch", 48: "account_budget",
                49: "douyin_pc", 50: "douyin_pc", 51: "douyin_pc",
            }.get(code, "worker" if message else None)
            await self.repo.finish(token, outcome, message, error_code=error_code, operation=operation)


_service = None


def get_task_service():
    global _service
    if _service is None:
        _service = TaskService()
    return _service
