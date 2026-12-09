# -*- coding: utf-8 -*-
# Copyright (c) 2025 relakkes@gmail.com
#
# This file is part of MediaCrawler project.
# Repository: https://github.com/NanmiCoder/MediaCrawler/blob/main/api/services/crawler_manager.py
# GitHub: https://github.com/NanmiCoder
# Licensed under NON-COMMERCIAL LEARNING LICENSE 1.1
#
# 声明：本代码仅供学习和研究目的使用。使用者应遵守以下原则：
# 1. 不得用于任何商业用途。
# 2. 使用时应遵守目标平台的使用条款和robots.txt规则。
# 3. 不得进行大规模爬取或对平台造成运营干扰。
# 4. 应合理控制请求频率，避免给目标平台带来不必要的负担。
# 5. 不得用于任何非法或不当的用途。
#
# 详细许可条款请参阅项目根目录下的LICENSE文件。
# 使用本代码即表示您同意遵守上述原则和LICENSE中的所有条款。

import asyncio
import os
import signal
import subprocess
from typing import Callable, Optional, List
from datetime import datetime
from pathlib import Path

from ..schemas import CrawlerStartRequest, LogEntry


class CrawlerManager:
    """Crawler process manager"""

    def __init__(self, task_id: Optional[str] = None, shard_id: Optional[str] = None,
                 log_callback: Optional[Callable[[LogEntry], None]] = None,
                 qr_code_path: Optional[Path] = None):
        self._lock = asyncio.Lock()
        self.process: Optional[subprocess.Popen[str]] = None
        self.status = "idle"
        self.started_at: Optional[datetime] = None
        self.current_config: Optional[CrawlerStartRequest] = None
        self.error_message: Optional[str] = None
        self._log_id = 0
        self._logs: List[LogEntry] = []
        self._read_task: Optional[asyncio.Task[None]] = None
        # Project root directory
        self._project_root = Path(__file__).parent.parent.parent
        # Log queue - for pushing to WebSocket
        self._log_queue: Optional[asyncio.Queue] = None
        self.task_id = task_id
        self.shard_id = shard_id
        self._log_callback = log_callback
        self._qr_code_path_override = qr_code_path

    @property
    def logs(self) -> List[LogEntry]:
        return self._logs

    def get_log_queue(self) -> asyncio.Queue:
        """Get or create log queue"""
        if self._log_queue is None:
            self._log_queue = asyncio.Queue()
        return self._log_queue

    def is_running(self) -> bool:
        """Return whether the crawler subprocess is still running."""
        return bool(self.process and self.process.poll() is None)

    def get_qr_code_path(self) -> Optional[Path]:
        """Return the configured QR code path, if QR persistence is enabled."""
        configured_path = str(self._qr_code_path_override) if self._qr_code_path_override else os.getenv("MEDIACRAWLER_QR_CODE_PATH")
        if not configured_path:
            return None

        path = Path(configured_path)
        if not path.is_absolute():
            path = self._project_root / path
        return path

    def clear_qr_code(self) -> None:
        """Remove a QR code from the previous or completed crawler task."""
        path = self.get_qr_code_path()
        if path is None:
            return
        try:
            path.unlink(missing_ok=True)
        except OSError:
            # A stale or inaccessible QR file must not prevent a new task from starting.
            pass

    def get_qr_code_info(self) -> dict:
        """Return QR code availability and a cache-busting file version."""
        path = self.get_qr_code_path()
        if not self.is_running() or path is None:
            return {"ready": False, "updated_at": None}

        try:
            stat = path.stat()
        except FileNotFoundError:
            return {"ready": False, "updated_at": None}
        except OSError:
            return {"ready": False, "updated_at": None}

        if not path.is_file() or stat.st_size == 0:
            return {"ready": False, "updated_at": None}
        return {"ready": True, "updated_at": stat.st_mtime_ns // 1_000_000}

    def _log(self, message: str, level: str = "info") -> None:
        """Record a log entry and queue it for WebSocket clients."""
        self._log_id += 1
        entry = LogEntry(
            id=self._log_id,
            timestamp=datetime.now().strftime("%H:%M:%S"),
            level=level,
            message=message
        )
        self._logs.append(entry)
        # Keep last 500 logs
        if len(self._logs) > 500:
            self._logs = self._logs[-500:]
        if self._log_queue is not None:
            try:
                self._log_queue.put_nowait(entry)
            except asyncio.QueueFull:
                pass
        if self._log_callback is not None:
            try:
                self._log_callback(entry)
            except Exception:
                # A persistence/logging sink must never stop the crawler process.
                pass

    def _parse_log_level(self, line: str) -> str:
        """Parse log level"""
        line_upper = line.upper()
        if "ERROR" in line_upper or "FAILED" in line_upper:
            return "error"
        elif "WARNING" in line_upper or "WARN" in line_upper:
            return "warning"
        elif "SUCCESS" in line_upper or "完成" in line or "成功" in line:
            return "success"
        elif "DEBUG" in line_upper:
            return "debug"
        return "info"

    async def start(self, config: CrawlerStartRequest) -> bool:
        """Start crawler process"""
        async with self._lock:
            if self.is_running():
                return False

            self.process = None
            self.clear_qr_code()

            # Clear old logs
            self._logs = []
            self.error_message = None
            self._log_id = 0

            # Clear pending queue (don't replace object to avoid WebSocket broadcast coroutine holding old queue reference)
            if self._log_queue is None:
                self._log_queue = asyncio.Queue()
            else:
                try:
                    while True:
                        self._log_queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass

            # Build command line arguments
            cmd = self._build_command(config)

            self._log("Starting crawler subprocess")

            try:
                # Start subprocess
                process = subprocess.Popen(
                    cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    bufsize=1,
                    start_new_session=os.name == "posix",
                    cwd=str(self._project_root),
                    env={
                        **os.environ,
                        "PYTHONUNBUFFERED": "1",
                        "PYTHONIOENCODING": "utf-8",
                        **({"MEDIACRAWLER_TASK_ID": self.task_id} if self.task_id else {}),
                        **({"MEDIACRAWLER_TASK_SHARD_ID": self.shard_id} if self.shard_id else {}),
                        **({"MEDIACRAWLER_QR_CODE_PATH": str(self.get_qr_code_path())} if self.get_qr_code_path() else {}),
                    },
                )

                self.process = process
                self.status = "running"
                self.started_at = datetime.now()
                self.current_config = config

                self._log(
                    f"Crawler started on platform: {config.platform.value}, type: {config.crawler_type.value}",
                    "success",
                )
                self._read_task = asyncio.create_task(self._read_output(process))

                return True
            except Exception as e:
                self.status = "error"
                self.error_message = str(e)
                self._log(f"Failed to start crawler: {e}", "error")
                return False

    async def stop(self) -> bool:
        """Stop the current crawler, or succeed if it has already exited."""
        async with self._lock:
            process = self.process
            if process is None or process.poll() is not None:
                self._refresh_exit_status()
                self.clear_qr_code()
                return True

            self.status = "stopping"
            self._log("Sending SIGTERM to crawler process...", "warning")
            try:
                process.terminate()
                try:
                    await asyncio.to_thread(process.wait, timeout=15)
                except subprocess.TimeoutExpired:
                    self._log("Process not responding, sending SIGKILL...", "warning")
                    if os.name == "posix":
                        # uv may still have a Python child after the wrapper is killed.
                        os.killpg(process.pid, signal.SIGKILL)
                    else:
                        process.kill()
                    await asyncio.to_thread(process.wait, timeout=5)
            except (OSError, subprocess.TimeoutExpired) as exc:
                if process.poll() is None:
                    self.status = "running"
                    self.error_message = f"Error stopping crawler: {exc}"
                    self._log(self.error_message, "error")
                    return False
            except asyncio.CancelledError:
                self.status = "running"
                self._refresh_exit_status()
                raise

            self.status = "idle"
            self.current_config = None
            self.error_message = None
            self.clear_qr_code()
            self._log("Crawler process terminated")
            return True

    def _refresh_exit_status(self) -> None:
        """Resolve a finished process independently of its log reader."""
        if self.status != "running" or self.process is None:
            return
        exit_code = self.process.poll()
        if exit_code is None:
            return

        self.clear_qr_code()
        if exit_code == 0:
            self.status = "idle"
            self.error_message = None
            self._log("Crawler completed successfully", "success")
        else:
            self.status = "error"
            self.error_message = f"Crawler exited with code: {exit_code}"
            self._log(self.error_message, "error")

    def get_status(self) -> dict:
        """Get current status"""
        self._refresh_exit_status()
        return {
            "status": self.status,
            "platform": self.current_config.platform.value if self.current_config else None,
            "crawler_type": self.current_config.crawler_type.value if self.current_config else None,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "error_message": self.error_message
        }

    def _build_command(self, config: CrawlerStartRequest) -> list:
        """Build main.py command line arguments"""
        cmd = ["uv", "run", "python", "main.py"]

        cmd.extend(["--platform", config.platform.value])
        cmd.extend(["--lt", config.login_type.value])
        cmd.extend(["--type", config.crawler_type.value])
        cmd.extend(["--save_data_option", config.save_option.value])

        # Pass different arguments based on crawler type
        if config.crawler_type.value == "search" and config.keywords:
            cmd.extend(["--keywords", config.keywords])
        elif config.crawler_type.value == "detail" and config.specified_ids:
            cmd.extend(["--specified_id", config.specified_ids])
        elif config.crawler_type.value == "creator" and config.creator_ids:
            cmd.extend(["--creator_id", config.creator_ids])

        if config.start_page != 1:
            cmd.extend(["--start", str(config.start_page)])

        cmd.extend(["--get_comment", "true" if config.enable_comments else "false"])
        cmd.extend(["--get_sub_comment", "true" if config.enable_sub_comments else "false"])
        cmd.extend(["--get_media", "true" if config.enable_media else "false"])

        if config.max_notes_count is not None:
            cmd.extend(["--crawler_max_notes_count", str(config.max_notes_count)])

        if config.max_comments_count is not None:
            cmd.extend(["--max_comments_count_singlenotes", str(config.max_comments_count)])

        if config.cookies:
            cmd.extend(["--cookies", config.cookies])

        cmd.extend(["--headless", "true" if config.headless else "false"])

        return cmd

    async def _read_output(self, process: subprocess.Popen[str]) -> None:
        """Read logs from this process until EOF, including its final lines."""
        stream = process.stdout
        assert stream is not None
        try:
            while line := await asyncio.to_thread(stream.readline):
                if process is not self.process:
                    return
                line = line.strip()
                if line:
                    self._log(line, self._parse_log_level(line))
        except (OSError, ValueError) as exc:
            if process is self.process:
                self._log(f"Error reading output: {exc}", "error")
        finally:
            await asyncio.to_thread(stream.close)

        await asyncio.to_thread(process.wait)
        if process is self.process:
            self._refresh_exit_status()


# Global singleton
crawler_manager = CrawlerManager()
