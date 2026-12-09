"""Regression tests for crawler log decoding and stopping tasks."""

import asyncio
import subprocess
import sys
from unittest.mock import Mock

import pytest

from api.schemas.crawler import CrawlerStartRequest
from api.services.crawler_manager import CrawlerManager


@pytest.fixture
def manager(monkeypatch, tmp_path):
    manager = CrawlerManager()
    monkeypatch.setenv("MEDIACRAWLER_QR_CODE_PATH", str(tmp_path / "login.png"))
    return manager


@pytest.mark.asyncio
async def test_malformed_output_does_not_drop_following_logs(monkeypatch, manager):
    monkeypatch.setenv("PYTHONIOENCODING", "ascii")
    command = [sys.executable, "-c", r'''
import sys
print("正常中文")
sys.stdout.buffer.write(b"\xe5invalid\n")
print("后续日志", end="")
sys.exit(7)
''']
    monkeypatch.setattr(manager, "_build_command", lambda config: command)

    started = await manager.start(CrawlerStartRequest(platform="xhs"))
    assert started
    await asyncio.wait_for(manager._read_task, timeout=5)

    assert [entry.message for entry in manager.logs][-4:] == [
        "正常中文", "\ufffdinvalid", "后续日志", "Crawler exited with code: 7",
    ]
    status = manager.get_status()
    assert status["status"] == "error"
    assert status["error_message"] == "Crawler exited with code: 7"


@pytest.mark.asyncio
@pytest.mark.parametrize(("exit_code", "expected_status"), [(0, "idle"), (7, "error")])
async def test_finished_process_is_detected_without_a_log_reader(manager, exit_code, expected_status):
    manager.process = Mock(spec=subprocess.Popen)
    manager.process.poll.return_value = exit_code
    manager.status = "running"
    qr = manager.get_qr_code_path()
    qr.write_bytes(b"test")

    first = await manager.stop()
    status = manager.get_status()
    second = await manager.stop()

    assert first and second
    assert status["status"] == expected_status
    assert not qr.exists()
    manager.process.terminate.assert_not_called()
    assert len(manager.logs) == 1


@pytest.mark.asyncio
async def test_status_reconciles_an_exited_process_before_stop(manager):
    manager.process = Mock(spec=subprocess.Popen)
    manager.process.poll.return_value = 0
    manager.status = "running"

    status = manager.get_status()

    assert status["status"] == "idle"
    assert status["error_message"] is None


@pytest.mark.asyncio
async def test_stop_waits_for_running_process_to_exit(monkeypatch, manager):
    command = [sys.executable, "-c", r'''
import sys
import time
sys.stdout.buffer.write(b"\xe5invalid\n")
print("ready to stop")
time.sleep(60)
''']
    monkeypatch.setattr(manager, "_build_command", lambda config: command)

    async def wait_for_ready():
        queue = manager.get_log_queue()
        while (await queue.get()).message != "ready to stop":
            pass

    assert await manager.start(CrawlerStartRequest(platform="xhs"))
    try:
        await asyncio.wait_for(wait_for_ready(), timeout=5)
        first, second = await asyncio.gather(
            manager.stop(), manager.stop()
        )
        await asyncio.wait_for(manager._read_task, timeout=5)

        assert first and second
        assert manager.process.poll() is not None
        assert manager.get_status()["status"] == "idle"
        assert any(entry.message == "Crawler process terminated" for entry in manager.logs)
    finally:
        if manager.is_running():
            manager.process.kill()
            await asyncio.to_thread(manager.process.wait, timeout=5)


@pytest.mark.asyncio
async def test_stop_failure_leaves_live_process_running(manager):
    manager.process = Mock(spec=subprocess.Popen)
    manager.process.poll.return_value = None
    manager.process.terminate.side_effect = PermissionError("cannot signal process")
    manager.status = "running"

    response = await manager.stop()
    status = manager.get_status()

    assert not response
    assert status["status"] == "running"
    assert "cannot signal process" in status["error_message"]
