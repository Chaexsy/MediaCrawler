"""Manual browser sessions keep the original task, profile lease and checkpoints."""

import asyncio
import base64
import json
import os
import tempfile
from uuid import uuid4
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from api.main import app
from api.services import browser_verification as bridge, task_service
from database import task_mapping as ctx, task_models as m
from tests.test_task_queue import repo, draft
from tests.test_xhs_qr_login import browser_session


async def blocked_task(repo, monkeypatch, **kwargs):
    task = await draft(repo, **kwargs)
    await repo.action(task["task_id"], "start")
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    await ctx.login_state(True)
    await ctx.save("xhs", {"note_id": "saved"})
    await ctx.checkpoint("search", page=16, search_id="retained")
    await repo.finish(claim["lease_token"], "failed", "HTTP 461")
    return task, claim


@pytest.mark.asyncio
async def test_open_uses_original_task_and_account_with_atomic_repeated_requests(repo, monkeypatch):
    task, old = await blocked_task(repo, monkeypatch)
    url = f"/api/tasks/{task['task_id']}/shards/{old['shard_id']}/verification"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        responses = await asyncio.gather(client.post(url), client.post(url))
        assert [r.status_code for r in responses] == [200, 200]
        assert responses[0].json()["shards"][0]["verification"] == responses[1].json()["shards"][0]["verification"]
        assert (await client.get("/api/tasks")).json()["total"] == 1
        assert (await client.post(url, headers={"Origin": "https://other.example"})).status_code == 403
        assert (await client.post(url + "/control", json={"action": "eval", "code": "bad"})).status_code == 422
    claim = await repo.claim_shard("worker")
    assert claim["account_id"] == old["account_id"]
    assert claim["shard_id"] == old["shard_id"]
    assert claim["current_page"] == 16
    current = await repo.get_task(task["task_id"])
    assert current["content_count"] == 1 and current["config_fingerprint"] == task["config_fingerprint"]
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    assert (await ctx.progress("search"))["search_id"] == "retained"


@pytest.mark.asyncio
async def test_cancel_preparing_and_reject_stale_session(repo, monkeypatch):
    task, old = await blocked_task(repo, monkeypatch)
    opened = await repo.reauthenticate(task["task_id"], old["shard_id"], manual=True)
    session = opened["shards"][0]["verification"]["session_id"]
    with pytest.raises(ValueError):
        await repo.cancel_pending_verification(task["task_id"], old["shard_id"], str(uuid4()))
    closed = await repo.cancel_pending_verification(task["task_id"], old["shard_id"], session)
    assert closed["status"] == "paused" and closed["content_count"] == 1
    assert await repo.claim_shard("worker") is None


@pytest.mark.asyncio
async def test_manual_target_has_priority_over_other_pending_shards(repo, monkeypatch):
    task = await draft(repo, targets=["first", "second"])
    await repo.action(task["task_id"], "start")
    first = await repo.claim_shard("worker")
    await repo.finish(first["lease_token"], "completed")
    second = await repo.claim_shard("worker")
    await repo.finish(second["lease_token"], "failed", "HTTP 461")
    async with repo.write() as db:
        (await db.get(m.CrawlerTaskShard, first["shard_id"])).status = "queued"
    await repo.reauthenticate(task["task_id"], second["shard_id"], manual=True)
    resumed = await repo.claim_shard("worker")
    assert resumed["shard_id"] == second["shard_id"]


async def wait_ready(repo, task_id, session_task):
    async with asyncio.timeout(5):
        while True:
            if session_task.done():
                await session_task
            task = await repo.get_task(task_id)
            if task["shards"][0]["verification"]["phase"] in ("awaiting_human", "awaiting_access"):
                return task["shards"][0]["verification"]["session_id"]
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != "posix", reason="ECS shared Unix sockets")
@pytest.mark.parametrize("finish", ["continue", "close", "stop", "timeout", "disconnect", "detach_disconnect"])
async def test_browser_rpc_inputs_fencing_and_cleanup(repo, monkeypatch, finish):
    task, old = await blocked_task(repo, monkeypatch)
    opened = await repo.reauthenticate(task["task_id"], old["shard_id"], manual=True)
    expected_session = opened["shards"][0]["verification"]["session_id"]
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    page = MagicMock()
    for name in ("goto", "set_viewport_size", "reload"):
        setattr(page, name, AsyncMock())
    page.screenshot = AsyncMock(return_value=b"jpeg-bytes")
    page.mouse = AsyncMock()
    page.keyboard = AsyncMock()
    checker = AsyncMock(return_value=True)
    with tempfile.TemporaryDirectory(prefix="browser-qa-") as directory:
        monkeypatch.setenv("MEDIACRAWLER_TASK_QR_DIR", directory)
        session = bridge.BrowserVerification(page, checker, timeout=15)
        running = asyncio.create_task(session.run("https://www.xiaohongshu.com/search_result"))
        try:
            session_id = await wait_ready(repo, task["task_id"], running)
            assert session_id == expected_session
            owner = uuid4()
            sequence = 0

            async def command(action, **kwargs):
                nonlocal sequence
                sequence += 1
                return await bridge.browser_command(repo, task["task_id"], claim["shard_id"], bridge.BrowserCommand(
                    session_id=session_id, controller_id=owner, action=action, sequence=sequence,
                    control_version=session.control_version, **kwargs))

            await command("attach")
            response = await command("frame")
            assert base64.b64decode(response["image"]) == b"jpeg-bytes"
            with pytest.raises(ValueError):
                await bridge.browser_command(repo, task["task_id"], claim["shard_id"], bridge.BrowserCommand(
                    session_id=session_id, controller_id=uuid4(), action="attach"))
            with pytest.raises(ValueError):
                await bridge.live_socket(repo, task["task_id"], claim["shard_id"], uuid4())
            if finish in ("timeout", "disconnect", "detach_disconnect"):
                if finish == "detach_disconnect":
                    await command("detach")
                    assert session.controller is None and not session.finished.is_set()
                # Finish RPC checks before expiring the session, including disconnected clients.
                assert not session.finished.is_set()
                session.timeout = 0.3
                with pytest.raises(bridge.VerificationClosed):
                    await asyncio.wait_for(running, 3)
            elif finish == "stop":
                await repo.action(task["task_id"], "stop")
                with pytest.raises(ValueError):
                    await command("pointer", event="down", x=20, y=30)
                with pytest.raises(ctx.BoundaryExit):
                    await asyncio.wait_for(running, 3)
                page.mouse.down.assert_not_awaited()
            else:
                await command("pointer", event="down", x=20, y=30)
                duplicate = bridge.BrowserCommand(session_id=session_id, controller_id=owner,
                    action="pointer", sequence=sequence, event="down", x=20, y=30,
                    control_version=session.control_version)
                await bridge.browser_command(repo, task["task_id"], claim["shard_id"], duplicate)
                page.mouse.down.assert_awaited_once()
                await command("pointer", event="move", x=140, y=30)
                await command("pointer", event="up", x=140, y=30)
                await command("text", text="private-user-input")
                await command("key", key="Enter")
                await command(finish)
                if finish == "close":
                    with pytest.raises(bridge.VerificationClosed):
                        await asyncio.wait_for(running, 3)
                else:
                    await asyncio.wait_for(running, 3)
                    assert (await ctx.progress("verification"))["phase"] == "verified"
                    assert (await repo.get_task(task["task_id"]))["status"] == "running"
                page.keyboard.insert_text.assert_awaited_once_with("private-user-input")
                assert "private-user-input" not in json.dumps(await repo.logs(task["task_id"]))
            assert not bridge.socket_path(claim["lease_token"]).exists()
            assert (await repo.get_task(task["task_id"]))["content_count"] == 1
        finally:
            if not running.done():
                running.cancel()
            await asyncio.gather(running, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != "posix", reason="ECS shared Unix sockets")
async def test_two_pages_can_transfer_control_and_old_requests_are_fenced(repo, monkeypatch):
    task, old = await blocked_task(repo, monkeypatch)
    await repo.reauthenticate(task["task_id"], old["shard_id"], manual=True)
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    page = MagicMock()
    page.goto = page.set_viewport_size = AsyncMock()
    page.screenshot = AsyncMock(return_value=b"frame")
    page.mouse, page.keyboard = AsyncMock(), AsyncMock()
    with tempfile.TemporaryDirectory(prefix="browser-qa-") as directory:
        monkeypatch.setenv("MEDIACRAWLER_TASK_QR_DIR", directory)
        session = bridge.BrowserVerification(page, AsyncMock(return_value=True))
        running = asyncio.create_task(session.run("https://www.xiaohongshu.com/search_result"))
        try:
            session_id = await wait_ready(repo, task["task_id"], running)
            first, second, third = [str(uuid4()) for _ in range(3)]
            endpoint = f"/api/tasks/{task['task_id']}/shards/{claim['shard_id']}/verification/control"
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                async def command(controller, action, version=0, sequence=1, **kwargs):
                    return await client.post(endpoint, json={
                        "session_id": session_id, "controller_id": controller, "action": action,
                        "control_version": version, "sequence": sequence, **kwargs,
                    })

                attached = await command(first, "attach")
                v1 = attached.json()["control_version"]
                assert attached.status_code == 200
                busy = await command(second, "attach")
                assert busy.status_code == 409
                assert busy.json()["detail"]["code"] == "controller_busy"
                assert busy.json()["detail"]["control_version"] == v1
                await command(first, "pointer", v1, 100, event="down", x=10, y=10)
                taken = await command(second, "takeover", v1)
                assert taken.status_code == 200
                v2 = taken.json()["control_version"]
                assert v2 > v1
                page.mouse.up.assert_awaited_once()
                assert not session.pressed
                assert (await command(second, "takeover", v1)).json()["control_version"] == v2
                for action in ("frame", "text", "close", "detach"):
                    rejected = await command(first, action, v1, 101, text="stale input")
                    assert rejected.status_code == 409
                    assert rejected.json()["detail"]["code"] == "controller_replaced"
                assert (await command(third, "takeover", v1)).status_code == 409
                assert not session.finished.is_set()
                assert (await command(second, "text", v2, 2, text="接管后输入")).status_code == 200
                page.keyboard.insert_text.assert_awaited_once_with("接管后输入")

                # Returning to a former page grants a new version and rejects its delayed input.
                v3 = (await command(first, "takeover", v2)).json()["control_version"]
                assert (await command(first, "text", v1, 102, text="delayed input")).status_code == 409
                assert (await command(first, "frame", v3)).status_code == 200
                assert (await command(first, "detach", v3)).status_code == 200
                assert not session.finished.is_set()
                assert (await repo.get_task(task["task_id"]))["status"] == "awaiting_login"

                # A refreshed page can attach immediately during the disconnect grace period.
                refreshed = await command(third, "attach")
                assert refreshed.status_code == 200
                v4 = refreshed.json()["control_version"]
                assert v4 > v3
                assert (await command(first, "close", v3, 103)).status_code == 409
                assert (await command(third, "continue", v4, 2)).status_code == 200
                await asyncio.wait_for(running, 3)
                assert (await repo.get_task(task["task_id"]))["content_count"] == 1
        finally:
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)


@pytest.mark.asyncio
async def test_supervisor_pauses_on_manual_window_close(repo, monkeypatch):
    task, old = await blocked_task(repo, monkeypatch)
    await repo.reauthenticate(task["task_id"], old["shard_id"], manual=True)
    claim = await repo.claim_shard("worker")
    process = MagicMock()
    process.returncode = 32
    process.wait = AsyncMock(return_value=32)
    process.stdout.read = AsyncMock(return_value=b"")
    monkeypatch.setattr(task_service.asyncio, "create_subprocess_exec", AsyncMock(return_value=process))
    monkeypatch.setattr(task_service, "end_group", lambda *args: None)
    await task_service.TaskService(repo).execute(claim)
    assert (await repo.get_task(task["task_id"]))["status"] == "paused"
    assert await repo.claim_shard("worker") is None


@pytest.mark.asyncio
async def test_sibling_requests_are_cancelled_before_manual_control():
    from media_platform.xhs.core import gather_requests
    from media_platform.xhs.exception import VerificationRequiredError

    cancelled = asyncio.Event()
    async def pending():
        try:
            await asyncio.sleep(60)
        finally:
            cancelled.set()
    async def blocked():
        await asyncio.sleep(0.01)
        raise VerificationRequiredError("blocked", status_code=461)
    with pytest.raises(VerificationRequiredError):
        await gather_requests([pending(), blocked()])
    assert cancelled.is_set()


@pytest.mark.asyncio
async def test_access_challenge_keeps_browser_and_retries_after_manual_confirmation(repo, monkeypatch, browser_session):
    import config
    from media_platform.xhs.client import XiaoHongShuClient
    from media_platform.xhs.exception import VerificationRequiredError

    task = await draft(repo, targets=["小鸟 捡"])
    await repo.action(task["task_id"], "start")
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    monkeypatch.setattr(config, "XHS_MANUAL_VERIFICATION", False, raising=False)
    monkeypatch.setattr(config, "XHS_FORCE_QR_LOGIN", False, raising=False)
    monkeypatch.setattr(XiaoHongShuClient, "pong", AsyncMock(return_value=True))
    crawler, browser, page = browser_session
    crawler.search.side_effect = [VerificationRequiredError("blocked", status_code=461), None]
    crawler.manual_verification = AsyncMock()
    await crawler.start()
    crawler.launch_browser.assert_awaited_once()
    crawler.manual_verification.assert_awaited_once()
    assert "461" in crawler.manual_verification.await_args.args[0]
    assert crawler.search.await_count == 2
    assert crawler.context_page is page and crawler.browser_context is browser
    browser.clear_cookies.assert_not_called()


@pytest.mark.asyncio
async def test_requested_manual_window_probes_access_before_opening(repo, monkeypatch, browser_session):
    import config
    from media_platform.xhs.client import XiaoHongShuClient

    task = await draft(repo, targets=["小鸟 捡"])
    await repo.action(task["task_id"], "start")
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    monkeypatch.setattr(config, "XHS_MANUAL_VERIFICATION", True, raising=False)
    monkeypatch.setattr(config, "XHS_FORCE_QR_LOGIN", False, raising=False)
    pong = AsyncMock(return_value=True)
    monkeypatch.setattr(XiaoHongShuClient, "pong", pong)
    crawler, browser, _ = browser_session
    crawler.manual_verification = AsyncMock()
    await crawler.start()
    crawler.manual_verification.assert_not_awaited()
    crawler.search.assert_awaited_once()
    browser.clear_cookies.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != "posix", reason="ECS browser integration")
async def test_real_browser_frame_mouse_drag_and_text(repo, monkeypatch):
    from playwright.async_api import async_playwright
    from urllib.parse import quote

    task, old = await blocked_task(repo, monkeypatch)
    await repo.reauthenticate(task["task_id"], old["shard_id"], manual=True)
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    html = '<body style="margin:0"><input id="entry" style="position:absolute;left:10px;top:10px;width:200px;height:30px"><input id="slider" type="range" min="0" max="100" value="0" style="position:absolute;left:20px;top:100px;width:200px"></body>'
    with tempfile.TemporaryDirectory(prefix="browser-qa-") as directory:
        monkeypatch.setenv("MEDIACRAWLER_TASK_QR_DIR", directory)
        async with async_playwright() as pw:
            browser = await pw.chromium.launch(headless=True, args=["--no-sandbox"])
            page = await browser.new_page()
            session = bridge.BrowserVerification(page, AsyncMock(return_value=True))
            running = asyncio.create_task(session.run("data:text/html," + quote(html)))
            try:
                session_id = await wait_ready(repo, task["task_id"], running)
                owner, sequence = uuid4(), 0
                async def command(action, **kwargs):
                    nonlocal sequence
                    sequence += 1
                    return await bridge.browser_command(repo, task["task_id"], claim["shard_id"], bridge.BrowserCommand(
                        session_id=session_id, controller_id=owner, sequence=sequence, action=action,
                        control_version=session.control_version, **kwargs))
                await command("attach")
                image = await command("frame")
                assert base64.b64decode(image["image"])[:2] == b"\xff\xd8"
                await command("pointer", event="down", x=40, y=25)
                await command("pointer", event="up", x=40, y=25)
                await command("text", text="人工输入")
                assert await page.locator("#entry").input_value() == "人工输入"
                await command("pointer", event="down", x=30, y=110)
                await command("pointer", event="move", x=180, y=110)
                await command("pointer", event="up", x=180, y=110)
                assert int(await page.locator("#slider").input_value()) > 50
                await command("continue")
                await asyncio.wait_for(running, 3)
            finally:
                running.cancel()
                await asyncio.gather(running, return_exceptions=True)
                await browser.close()
