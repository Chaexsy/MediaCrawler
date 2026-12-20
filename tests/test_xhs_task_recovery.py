"""Native time filters, old checkpoint migration and in-place QR recovery."""

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

import config
from api.main import app
from database import task_mapping as ctx, task_models as m
from media_platform.xhs import core
from media_platform.xhs.client import XiaoHongShuClient
from media_platform.xhs.search_filters import native_time_filter, time_bounds, card_outside_window
from tests.test_task_queue import repo, draft
from tests.test_xhs_qr_login import browser_session


@pytest.mark.parametrize("period,expected", [("1", "一天内"), ("7", "一周内"), ("30", "半年内"), ("180", "半年内"), ("365", None)])
def test_native_time_buckets(period, expected):
    now = datetime(2026, 12, 6, 8, tzinfo=timezone.utc)
    assert native_time_filter({"published_within": period}, now, now) == expected
    assert native_time_filter({}, now, now) is None


def test_relative_native_window_stays_stable_and_card_filter_preserves_uncertainty():
    anchor = datetime(2026, 12, 6, 8, tzinfo=timezone.utc)
    filters = {"published_within": "7"}
    for elapsed in (1, 7, 180, 365):
        assert native_time_filter(filters, anchor, anchor + timedelta(days=elapsed)) == "一周内"
    assert native_time_filter({"date_from": "2026-11-29"}, anchor, anchor + timedelta(days=1)) == "半年内"
    lower, upper = time_bounds(filters, anchor)
    assert card_outside_window({"time": (lower - timedelta(seconds=1)).timestamp() * 1000}, lower, upper)
    assert not card_outside_window({"time": lower.timestamp() * 1000}, lower, upper)
    assert card_outside_window({"corner_tag_info": [{"type": "publish_time", "text": "2025-12-06"}]}, lower, upper)
    assert not card_outside_window({"corner_tag_info": [{"type": "publish_time", "text": "11-29"}]}, lower, upper)
    assert not card_outside_window({}, lower, upper)


@pytest.mark.asyncio
async def test_native_filter_payload_and_legacy_calls():
    client = MagicMock()
    client.post = AsyncMock()
    for native in (None, "一天内", "一周内", "半年内"):
        await XiaoHongShuClient.get_note_by_keyword(client, "小鸟 捡", publish_time=native)
        data = client.post.await_args.args[1]
        assert data.get("filters") == ([{"type": "filter_note_time", "tags": [native]}] if native else None)
    with pytest.raises(ValueError):
        await XiaoHongShuClient.get_note_by_keyword(client, "word", publish_time="一年内")


@pytest.mark.asyncio
async def test_reauth_reuses_task_shard_and_preserves_progress(repo, monkeypatch):
    task = await draft(repo)
    tid = task["task_id"]
    await repo.action(tid, "start")
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    assert await ctx.save("xhs", {"note_id": "saved"})
    await ctx.checkpoint("search", page=16, search_id="old")
    await repo.finish(claim["lease_token"], "awaiting_login", "expired")
    before = await repo.get_task(tid)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        url = f"/api/tasks/{tid}/shards/{claim['shard_id']}/reauth"
        responses = await asyncio.gather(client.post(url), client.post(url))
        assert all(r.status_code == 200 for r in responses)
        assert all(r.json()["task_id"] == tid for r in responses)
        assert (await client.get("/api/tasks")).json()["total"] == 1
    after = await repo.get_task(tid)
    assert after["started_at"] == before["started_at"]
    assert after["content_count"] == 1 and after["shards"][0]["stored_content_count"] == 1
    assert after["shards"][0]["current_page"] == 16
    resumed = await repo.claim_shard("worker")
    assert resumed["shard_id"] == claim["shard_id"]
    assert resumed["account_id"] == claim["account_id"]
    monkeypatch.setenv("MEDIACRAWLER_LEASE", resumed["lease_token"])
    assert (await ctx.progress("reauth"))["requested"]
    assert (await ctx.progress("search"))["page"] == 16
    assert (await repo.reauthenticate(tid, claim["shard_id"]))["task_id"] == tid
    await ctx.login_state(False)
    assert (await repo.get_task(tid))["status"] == "awaiting_login"
    await ctx.login_state(True)
    assert not (await ctx.progress("reauth"))["requested"]
    qr_verified_at = (await repo.get_task(tid))["shards"][0]["reauth_verified_at"]
    assert qr_verified_at
    await asyncio.sleep(0.01)
    await ctx.login_state(True)
    assert (await repo.get_task(tid))["shards"][0]["reauth_verified_at"] == qr_verified_at
    async with repo.sessions() as db:
        account = await db.get(m.CrawlerAccount, claim["account_id"])
        assert account.login_status == "verified" and not account.needs_attention
    assert (await repo.get_task(tid))["status"] == "running"


@pytest.mark.asyncio
async def test_reauth_failure_can_retry_and_pause_is_respected(repo, monkeypatch):
    task = await draft(repo, targets=["first"])
    tid = task["task_id"]
    await repo.action(tid, "start")
    claim = await repo.claim_shard("worker")
    with pytest.raises(ValueError):
        await repo.reauthenticate(tid, claim["shard_id"])
    await repo.finish(claim["lease_token"], "awaiting_login", "expired")
    await repo.reauthenticate(tid, claim["shard_id"])
    again = await repo.claim_shard("worker")
    await repo.finish(again["lease_token"], "awaiting_login", "qr timeout")
    await repo.reauthenticate(tid, claim["shard_id"])
    third = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", third["lease_token"])
    await repo.action(tid, "pause")
    with pytest.raises(ctx.BoundaryExit):
        await ctx.login_state(True)
    await repo.finish(third["lease_token"], "interrupted")
    assert (await repo.get_task(tid))["status"] == "paused"


@pytest.mark.asyncio
@pytest.mark.parametrize("existing,force_qr", [(True, False), (False, False), (True, True)])
async def test_switch_login_checks_or_prompts_without_collecting(repo, monkeypatch, browser_session, existing, force_qr):
    from api.services import task_child
    from api.services.account_switch import start_switch_login, switch_account
    from main import CrawlerFactory
    from media_platform.xhs import login
    from tests.test_browser_accounts import account, request

    task = await draft(repo)
    tid = task["task_id"]
    await repo.action(tid, "pause")
    paused = await repo.get_task(tid)
    new = await account(repo)
    req = request(paused, new.account_id, force_qr=force_qr)
    await start_switch_login(repo, tid, req)
    claim = await repo.claim_shard("login-worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    crawler, browser, _ = browser_session
    browser.clear_cookies = AsyncMock()
    browser.close = AsyncMock()
    monkeypatch.setitem(CrawlerFactory.CRAWLERS, "xhs", lambda: crawler)

    async def query_self(client):
        authenticated = existing or login.utils.show_qrcode.called
        return {"success": authenticated, "data": {"result": {"success": authenticated}}}

    monkeypatch.setattr(XiaoHongShuClient, "query_self", query_self)
    with patch.dict(vars(config)), patch("logging.disable"):
        await task_child.main()
    assert browser.clear_cookies.await_count == int(force_qr)
    assert login.utils.show_qrcode.call_count == int(force_qr or not existing)
    crawler.search.assert_not_awaited()
    await repo.finish(claim["lease_token"], "completed")
    assert await repo.get_task(tid) == paused
    assert (await switch_account(repo, tid, req))["status"] == "paused"


@pytest.mark.asyncio
async def test_explicit_reauth_displays_qr_even_for_valid_previous_session(monkeypatch, browser_session):
    from media_platform.xhs import login

    crawler, browser, _ = browser_session
    monkeypatch.setattr(config, "XHS_FORCE_QR_LOGIN", True, raising=False)
    browser.clear_cookies = AsyncMock()
    monkeypatch.setattr(login, "LOGIN_POLL_INTERVAL_SECONDS", 0)
    monkeypatch.setattr(XiaoHongShuClient, "query_self", AsyncMock(return_value={"data": {"result": {"success": True}}}))
    await crawler.start()
    browser.clear_cookies.assert_awaited_once_with(name="web_session")
    login.utils.show_qrcode.assert_called_once()
    crawler.search.assert_awaited_once()


@pytest.mark.asyncio
async def test_native_search_restarts_old_page_and_stops_repeating_results(repo, monkeypatch):
    task = await draft(repo, targets=["小鸟 捡"], filters={"published_within": "7"})
    await repo.action(task["task_id"], "start")
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    started = datetime.fromisoformat((await repo.get_task(task["task_id"]))["started_at"])
    assert await ctx.save("xhs", {"note_id": "known", "time": (started - timedelta(hours=1)).timestamp() * 1000})
    await ctx.checkpoint("search", page=16, search_id="old")
    monkeypatch.setattr(config, "START_PAGE", 16)
    monkeypatch.setattr(config, "KEYWORDS", "小鸟 捡")
    monkeypatch.setattr(config, "SORT_TYPE", "time_descending")
    monkeypatch.setattr(config, "CRAWLER_MAX_SLEEP_SEC", 0)
    monkeypatch.setattr(config, "XHS_SEARCH_TIME", "一周内", raising=False)
    monkeypatch.setattr(config, "XHS_SEARCH_START_PAGE", 1, raising=False)
    monkeypatch.setattr(config, "XHS_TIME_BOUNDS", time_bounds(task["filters"], started), raising=False)
    crawler = MagicMock()
    crawler.xhs_client.get_note_by_keyword = AsyncMock(return_value={"has_more": True, "items": [
        {"id": "known"}, {"id": "new"},
        {"id": "old", "note_card": {"time": (started - timedelta(days=30)).timestamp() * 1000}},
    ]})
    crawler.get_note_detail_async_task = AsyncMock(return_value={"note_id": "new", "time": (started - timedelta(hours=1)).timestamp() * 1000})
    crawler.download_media = AsyncMock()
    crawler.batch_get_note_comments = AsyncMock()
    async def save_note(note):
        return await ctx.save("xhs", note)
    monkeypatch.setattr(core.xhs_store, "update_xhs_note", AsyncMock(side_effect=save_note))
    await core.XiaoHongShuCrawler.search(crawler)
    calls = crawler.xhs_client.get_note_by_keyword.await_args_list
    assert [c.kwargs["page"] for c in calls] == [1, 2, 3]
    assert all(c.kwargs["publish_time"] == "一周内" for c in calls)
    assert all(c.kwargs["search_id"] != "old" for c in calls)
    crawler.get_note_detail_async_task.assert_awaited_once()
    assert (await repo.get_task(task["task_id"]))["content_count"] == 2
    assert (await ctx.progress("search"))["stop_reason"] == "repeated_page"
    logs = await repo.logs(task["task_id"])
    assert any("时间排除 1" in row["message"] and "新增 1" in row["message"] for row in logs)
    assert any("连续三次" in row["message"] for row in logs)


@pytest.mark.parametrize("name,status,exit_code", [
    ("AuthenticationError", 401, 21),
    ("PlatformAccessError", 403, 28),
    ("VerificationRequiredError", 461, 29),
    ("VerificationRequiredError", 471, 30),
    ("RateLimitError", 429, 31),
])
def test_child_maps_access_reason_to_supervisor(monkeypatch, name, status, exit_code):
    from api.services import task_child
    from media_platform.xhs import exception

    async def blocked():
        raise getattr(exception, name)("blocked", status_code=status)

    monkeypatch.setattr(task_child, "main", blocked)
    assert task_child.run() == exit_code


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_code,http_status", [(29, 461), (30, 471), (31, 429)])
async def test_verified_account_survives_search_block_and_can_retry(
    repo, monkeypatch, exit_code, http_status
):
    from api.services import task_service

    task = await draft(repo, targets=["小鸟 捡"])
    tid = task["task_id"]
    await repo.action(tid, "start")
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    await ctx.login_state(True)
    assert await ctx.save("xhs", {"note_id": "saved"})
    await ctx.checkpoint("search", page=3)

    process = MagicMock()
    process.returncode = exit_code
    process.wait = AsyncMock(return_value=exit_code)
    process.stdout.read = AsyncMock(return_value=b"")
    monkeypatch.setattr(task_service.asyncio, "create_subprocess_exec", AsyncMock(return_value=process))
    monkeypatch.setattr(task_service, "end_group", lambda *args: None)
    await task_service.TaskService(repo).execute(claim)

    blocked = await repo.get_task(tid)
    assert blocked["status"] == "failed"
    assert str(http_status) in blocked["last_error"]
    assert blocked["content_count"] == 1
    assert blocked["shards"][0]["current_page"] == 3
    async with repo.sessions() as db:
        account = await db.get(m.CrawlerAccount, claim["account_id"])
        assert account.login_status == "verified"
        assert not account.needs_attention
    assert await repo.claim_shard("worker") is None
    await repo.action(tid, "retry")
    resumed = await repo.claim_shard("worker")
    assert resumed["task_id"] == tid
    assert resumed["shard_id"] == claim["shard_id"]
    assert resumed["account_id"] == claim["account_id"]
    monkeypatch.setenv("MEDIACRAWLER_LEASE", resumed["lease_token"])
    assert not (await ctx.progress("reauth")).get("requested")
    assert (await ctx.progress("search"))["page"] == 3
