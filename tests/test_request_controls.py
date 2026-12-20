"""Regression tests for the managed queue and platform stop conditions, all offline."""
import asyncio
from datetime import timedelta, timezone
from email.utils import format_datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import httpx
import pytest
from alembic import command
from sqlalchemy import text

import config
from api.services import account_risk, browser_verification, task_store
from api.services.account_switch import switch_account
from api.services.task_store import utcnow
from database import raw_archive, task_mapping as ctx, task_models as m
from database.migrate import configuration, upgrade
from media_downloader import MediaDownloader, MediaItem, MediaType
from media_platform.douyin.client import DouYinClient
from media_platform.douyin.core import DouYinCrawler
from media_platform.douyin.exception import DataFetchError
from media_platform.weibo.client import WeiboClient
from media_platform.weibo.core import WeiboCrawler
from media_platform.xhs.client import XiaoHongShuClient
from tests.test_browser_accounts import account, verified_request
from tests.test_task_queue import draft, repo
from tools.request_guard import AccountCoolingDown, RequestGuard, human_review, retry_seconds


async def start(repo, monkeypatch, **kwargs):
    task = await draft(repo, **{"targets": ["bird"], **kwargs})
    await repo.action(task["task_id"], "start")
    shard = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", shard["lease_token"])
    return task["task_id"], shard


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["xhs", "dy", "wb"])
async def test_schedule_after_two_switches_and_stale_queued_assignment(repo, monkeypatch, platform):
    tid, first = await start(repo, monkeypatch, platform=platform, targets=["a", "b"], schedule_interval_minutes=5)
    await repo.finish(first["lease_token"], "completed")
    second = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", second["lease_token"])
    await ctx.checkpoint("comments", "done", done=True, cursor="old")
    await repo.action(tid, "pause")
    await repo.finish(second["lease_token"], "interrupted")
    for _ in range(2):
        target = await account(repo, platform)
        task = await repo.get_task(tid)
        switched = await switch_account(repo, tid, await verified_request(repo, task, target.account_id))
        assert switched["status"] == "paused"
        assert switched["shards"][0]["account_id"] == first["account_id"]
    await repo.action(tid, "resume")
    last = await repo.claim_shard("worker")
    assert last["account_id"] == target.account_id
    monkeypatch.setenv("MEDIACRAWLER_LEASE", last["lease_token"])
    assert await ctx.progress("comments", "done") == {"done": True}
    await repo.finish(last["lease_token"], "completed")
    for trigger in ("scheduled", "manual", "scheduled", "manual"):
        if trigger == "manual":
            await repo.action(tid, "run")
        else:
            async with repo.write() as db:
                (await db.get(m.CrawlerTask, tid)).next_run_at = utcnow() - timedelta(seconds=1)
            assert await repo.enqueue_scheduled() == [tid]
        assert all(s["account_id"] is None for s in (await repo.get_task(tid))["shards"])
        async with repo.write() as db:
            (await db.get(m.CrawlerTaskShard, first["shard_id"])).account_id = first["account_id"]
        for _ in range(2):
            claim = await repo.claim_shard("worker")
            assert claim["account_id"] == target.account_id
            await repo.finish(claim["lease_token"], "completed")


@pytest.mark.asyncio
async def test_failed_diagnostics_block_browser_only_and_preserve_manual_pause(repo):
    browser = await draft(repo, platform="dy")
    other = await draft(repo, platform="tieba", targets=["b"])
    for task in (browser, other):
        await repo.action(task["task_id"], "start")
    await repo.register_worker("w", "host", 1, {"checks": {"browser_start": False}})
    claim = await repo.claim_shard("w")
    assert claim["platform"] == "tieba"
    await repo.finish(claim["lease_token"], "completed")
    await repo.update_worker_environment("w", {"checks": {"version": True}})
    assert await repo.claim_shard("w") is None
    await repo.update_worker_environment("w", {"checks": {"version": True}, "browser": "wrong"})
    assert await repo.claim_shard("w") is None
    await repo.set_worker_accepting("w", False)
    await repo.update_worker_environment("w", {"checks": {"version": True, "chromium": True, "browser_start": True}})
    assert await repo.claim_shard("w") is None
    await repo.set_worker_accepting("w", True)
    assert (await repo.claim_shard("w"))["platform"] == "dy"


@pytest.mark.asyncio
async def test_last_budget_slot_is_atomic_and_persists_until_next_round(repo, monkeypatch):
    tid, claim = await start(repo, monkeypatch, request_budget=1)
    acts = await asyncio.gather(*(RequestGuard().before_request() for _ in range(2)), return_exceptions=True)
    assert acts.count(None) == 1
    assert any(isinstance(err, ctx.BoundaryExit) and err.outcome == "budget" for err in acts)
    await repo.finish(claim["lease_token"], "paused")
    with pytest.raises(ValueError, match="预算"):
        await repo.action(tid, "resume")
    assert (await repo.get_task(tid))["requests_used"] == 1
    assert (await repo.action(tid, "run"))["requests_used"] == 0


@pytest.mark.asyncio
async def test_legacy_migration_restores_long_wait_and_preserves_running_progress(repo, monkeypatch):
    tid, claim = await start(repo, monkeypatch)
    await ctx.checkpoint("search", page=12, offset=40)
    event = await account_risk.record(repo, claim["account_id"], "rate_limited", "历史等待期",
        restriction_until=utcnow() + timedelta(seconds=60), evidence={"retry_after": "172800"})
    await repo.finish(claim["lease_token"], "interrupted")
    async with repo.engine.begin() as conn:
        await conn.run_sync(lambda sync: command.downgrade(configuration(sync), "20261208_browser_accounts_01"))
        await conn.run_sync(upgrade)
        await conn.run_sync(upgrade)
        assert (await conn.execute(text("SELECT COUNT(*) FROM crawler_account_risk_events"))).scalar() == 1
    state = await repo.get_task(tid)
    assert state["current_page"] == 12 and state["request_budget"] is None
    assert state["risk_blocked"] and state["requests_used"] == 0
    async with repo.sessions() as db:
        account_row = await db.get(m.CrawlerAccount, claim["account_id"])
        risk = await db.get(m.CrawlerRiskEvent, event)
        assert account_row.cooldown_until == risk.restriction_until == account_row.restriction_until
        assert risk.restriction_until > utcnow() + timedelta(hours=47)


@pytest.mark.asyncio
async def test_authorization_and_stop_rechecked_after_wait(repo, monkeypatch):
    tid, claim = await start(repo, monkeypatch, enable_media=False)
    guard = RequestGuard()
    for platform, purpose in (("dy", "business"), ("xhs", "media")):
        with pytest.raises(ctx.BoundaryExit) as caught:
            await guard.before_request(platform, purpose)
        assert caught.value.outcome == "authorization"
    await guard.before_request()

    async def restrict_while_waiting(_):
        await account_risk.record(repo, claim["account_id"], "restricted", "平台通知")

    monkeypatch.setattr("tools.request_guard.interruptible_wait", restrict_while_waiting)
    with pytest.raises(ctx.BoundaryExit):
        await guard.before_request()
    assert (await repo.get_task(tid))["requests_used"] == 1


@pytest.mark.asyncio
async def test_expired_authorization_and_idle_worker_pause(repo, monkeypatch):
    past = (utcnow() - timedelta(seconds=1)).replace(tzinfo=timezone.utc)
    task = await draft(repo, authorization_until=past)
    with pytest.raises(ValueError, match="授权"):
        await repo.action(task["task_id"], "start")
    tid, claim = await start(repo, monkeypatch)
    async with repo.write() as db:
        (await db.get(m.CrawlerTaskShard, claim["shard_id"])).last_progress_at = utcnow() - timedelta(hours=1)
    assert await repo.tick("worker", "worker", claim["lease_token"]) == "pause"
    await repo.finish(claim["lease_token"], "interrupted")
    current = await repo.get_task(tid)
    assert current["status"] == "paused" and "进展" in current["last_error"]


@pytest.mark.asyncio
async def test_multiple_restrictions_keep_longest_deadline_and_clear_separately(repo, monkeypatch):
    tid, claim = await start(repo, monkeypatch)
    aid = claim["account_id"]
    with pytest.raises(AccountCoolingDown):
        await RequestGuard().limited("120")
    deadline = utcnow() + timedelta(days=2)
    event = await account_risk.record(repo, aid, "rate_limited", "延长", restriction_until=deadline)
    await account_risk.record(repo, aid, "rate_limited", "短期限", restriction_until=utcnow())
    other = await account_risk.record(repo, aid, "restricted", "另一个事件")
    with pytest.raises(ValueError, match="逐项"):
        await account_risk.resolve(repo, aid, "确认")
    await account_risk.resolve(repo, aid, "确认", event_id=other)
    with pytest.raises(ValueError, match="期限"):
        await account_risk.resolve(repo, aid, "确认", event_id=event)
    async with repo.sessions() as db:
        row = await db.get(m.CrawlerAccount, aid)
        assert row.cooldown_until == row.restriction_until == deadline
        assert (await db.get(m.CrawlerRiskEvent, event)).restriction_until == deadline
    assert (await repo.get_task(tid))["risk_blocked"]
    assert retry_seconds("172800") == 172800
    assert 172790 <= retry_seconds(format_datetime(deadline.replace(tzinfo=timezone.utc))) <= 172800
    assert retry_seconds("9" * 100) is None


@pytest.mark.asyncio
async def test_retry_after_service_wait_is_shared_and_releases_slot(repo, monkeypatch):
    tid, claim = await start(repo, monkeypatch)
    other = await draft(repo)
    await repo.action(other["task_id"], "start")
    sender = MagicMock(return_value=httpx.Response(503, headers={"Retry-After": "3600"}))
    with pytest.raises(ctx.BoundaryExit) as caught:
        await RequestGuard().send(SimpleNamespace(proxy=None, timeout=1), "xhs", "GET", "https://example.test/",
                                  client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(sender)))
    assert caught.value.outcome == "service_wait" and sender.call_count == 1
    await repo.finish(claim["lease_token"], "service_wait")
    assert await repo.claim_shard("worker") is None
    current = await repo.get_task(tid)
    assert current["status"] == "queued" and not current["risk_blocked"]
    later = utcnow() + timedelta(hours=2)
    monkeypatch.setattr(task_store, "utcnow", lambda: later)
    assert await repo.claim_shard("worker")


@pytest.mark.asyncio
async def test_in_flight_limit_persists_even_if_paused_and_archive_fails(repo, monkeypatch):
    tid, claim = await start(repo, monkeypatch)

    async def receive(_):
        await repo.action(tid, "pause")
        return httpx.Response(429, headers={"Retry-After": "172800"})

    monkeypatch.setattr(raw_archive, "capture_http", AsyncMock(side_effect=raw_archive.RawArchiveError("disk")))
    with pytest.raises(raw_archive.RawArchiveError):
        await RequestGuard().send(SimpleNamespace(proxy=None, timeout=1), "xhs", "GET", "https://example.test/",
                                  client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(receive)))
    await repo.finish(claim["lease_token"], "failed")
    current = await repo.get_task(tid)
    assert current["status"] == "paused" and current["requests_used"] == 1
    assert [item["state"] for item in current["risk_events"]] == ["rate_limited"]


@pytest.mark.asyncio
@pytest.mark.parametrize("platform,endpoint,bad,good", [
    ("xhs", "/api/sns/web/v1/search/notes", {"success": True, "data": {"comments": []}},
        {"success": True, "data": {"items": []}}),
    ("dy", "/aweme/v1/web/general/search/single/", {"status_code": 0, "items": []}, {"status_code": 0, "data": []}),
    ("wb", "/api/container/getIndex", {"ok": 1, "data": {"login": True}}, {"ok": 1, "data": {"cards": []}}),
])
async def test_wrong_response_shape_cannot_clear_original_event(repo, monkeypatch, platform, endpoint, bad, good):
    tid, _ = await start(repo, monkeypatch, platform=platform)
    client_cls = {"xhs": XiaoHongShuClient, "dy": DouYinClient, "wb": WeiboClient}[platform]
    client = client_cls(headers={}, cookie_dict={}, playwright_page=MagicMock())
    client.update_cookies = AsyncMock()
    event = await client.request_guard.record("verification", "等待核验", retain_session=True)
    sender = MagicMock(side_effect=[httpx.Response(200, json=bad), httpx.Response(200, json=good)])
    monkeypatch.setattr(client_cls.__module__ + ".make_async_client",
                        lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(sender)))

    async def interact(panel, *args):
        assert not await panel.check()
        assert (await repo.get_task(tid))["risk_blocked"]
        assert await panel.check()

    monkeypatch.setattr(browser_verification.BrowserVerification, "run", interact)
    await human_review(client, lambda: client._request_once("GET", "https://example.test" + endpoint), event)
    current = await repo.get_task(tid)
    assert not current["risk_blocked"] and current["requests_used"] == sender.call_count == 2
    async with repo.sessions() as db:
        reviewed = await db.get(m.CrawlerRiskEvent, event)
        assert reviewed.review_count == 2 and reviewed.last_review_at is not None


@pytest.mark.asyncio
async def test_manual_review_rejects_empty_and_error_then_restores_schedule_once(repo, monkeypatch):
    tid, claim = await start(repo, monkeypatch, schedule_interval_minutes=5)
    event = await RequestGuard().record("verification", "待核验", retain_session=True)
    client = MagicMock(update_cookies=AsyncMock())
    responses = AsyncMock(side_effect=[{}, {"status_code": 888, "data": []}, {"status_code": 0, "data": []}])

    async def interact(session, *args):
        for _ in range(2):
            assert not await session.check()
            assert (await repo.get_task(tid))["risk_blocked"]
        assert await session.check()
        return session.result

    monkeypatch.setattr(browser_verification.BrowserVerification, "run", interact)
    assert await human_review(client, responses, event) == {"status_code": 0, "data": []}
    await repo.finish(claim["lease_token"], "completed")
    assert (await repo.get_task(tid))["next_run_at"]
    later = utcnow() + timedelta(minutes=20)
    monkeypatch.setattr(task_store, "utcnow", lambda: later)
    assert await repo.enqueue_scheduled() == [tid]
    assert await repo.enqueue_scheduled() == []


@pytest.mark.asyncio
async def test_verification_deadline_includes_initial_navigation(repo, monkeypatch):
    await start(repo, monkeypatch)
    page = MagicMock(set_viewport_size=AsyncMock())
    checker = AsyncMock()
    panel = browser_verification.BrowserVerification(page, checker, timeout=0.1)

    async def pending_navigation(_):
        await asyncio.Event().wait()

    panel.navigate = pending_navigation
    with pytest.raises(browser_verification.VerificationClosed):
        await asyncio.wait_for(panel.run("https://example.test/"), timeout=2)
    assert (await ctx.progress("verification"))["phase"] == "expired"
    checker.assert_not_awaited()


def test_empty_or_repeated_results_stop_even_if_cursor_advances(monkeypatch):
    monkeypatch.setenv("MEDIACRAWLER_LEASE", str(uuid4()))
    page = ctx.PageProgress("0")
    page.check(["a", "b"], cursor="1", more=True)
    for ids in ([], ["b", "a", "b"]):
        with pytest.raises(ctx.BoundaryExit) as caught:
            page.check(ids, cursor="2", more=True)
        assert caught.value.outcome == "pagination_stalled"
    page.check([], more=False)


@pytest.mark.asyncio
async def test_verification_explicit_single_attempt_and_overlapping_risk(repo, monkeypatch):
    tid, claim = await start(repo, monkeypatch, platform="dy")
    guard = RequestGuard()
    event = await guard.record("verification", "待确认", retain_session=True)
    with pytest.raises(ValueError, match="原验证窗口"):
        await account_risk.resolve(repo, claim["account_id"], "操作员", event_id=event)
    sender = MagicMock(return_value=httpx.Response(503))

    async def original():
        response = await guard.send(SimpleNamespace(proxy=None, timeout=1), "dy", "GET", "https://example.test/",
            client_factory=lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(sender)))
        await guard.classify(response)

    async def interact(panel, *args):
        panel.phase = "awaiting_human"
        owner = uuid4()
        await panel.perform(browser_verification.BrowserCommand(action="attach", controller_id=owner,
                                                                session_id=panel.session_id))
        for sequence in (1, 2):
            await panel.perform(browser_verification.BrowserCommand(action="check", sequence=sequence,
                session_id=panel.session_id, controller_id=owner, control_version=panel.control_version))
        assert panel.check_requested.is_set()
        panel.check_requested.clear()
        assert not await panel.check()
        assert not panel.check_requested.is_set()
        assert sender.call_count == 1 and (await repo.get_task(tid))["risk_blocked"]
        await account_risk.record(repo, claim["account_id"], "restricted", "平台另有限制")
        with pytest.raises(ctx.BoundaryExit):
            await panel.check()
        assert sender.call_count == 1

    monkeypatch.setattr(browser_verification.BrowserVerification, "run", interact)
    await human_review(MagicMock(update_cookies=AsyncMock()), original, event)
    assert len((await repo.get_task(tid))["risk_events"]) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["dy", "wb"])
async def test_reopening_completed_without_challenge_releases_next_shard(repo, monkeypatch, platform):
    tid, claim = await start(repo, monkeypatch, platform=platform, targets=["one", "two"])
    await repo.finish(claim["lease_token"], "paused")
    await repo.reauthenticate(tid, claim["shard_id"], manual=True)
    reopened = await repo.claim_shard("worker")
    assert reopened["account_id"] == claim["account_id"] and reopened["shard_id"] == claim["shard_id"]
    await repo.finish(reopened["lease_token"], "completed")
    assert (await repo.claim_shard("worker"))["target"] == "two"


@pytest.mark.asyncio
@pytest.mark.parametrize("finish", ["risk_wait", "completed"])
async def test_verification_of_other_shard_stops_reads_without_marking_its_account(repo, monkeypatch, finish):
    repo.sqlite = False
    people = [await account(repo), await account(repo)]
    tid, first = await start(repo, monkeypatch, save_option="db", targets=["one", "two"],
                             account_ids=[person.account_id for person in people])
    second = await repo.claim_shard("other")
    await RequestGuard().record("verification", "等待人工", retain_session=True)
    monkeypatch.setenv("MEDIACRAWLER_LEASE", second["lease_token"])
    with pytest.raises(ctx.BoundaryExit) as caught:
        await RequestGuard().before_request()
    assert caught.value.outcome == "risk_wait"
    await repo.finish(second["lease_token"], finish)
    assert await repo.tick("worker", "worker", first["lease_token"]) == ""
    task = await repo.get_task(tid)
    assert task["risk_blocked"] and not task["control_requested"]
    assert task["shards"][1]["status"] == ("queued" if finish == "risk_wait" else "completed")
    assert not await account_risk.events(repo, second["account_id"])
    assert not await repo.claim_shard("other")


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["xhs", "dy", "wb"])
async def test_auxiliary_reads_stop_on_429(repo, monkeypatch, platform):
    tid, claim = await start(repo, monkeypatch, platform=platform)
    page = AsyncMock()
    response = httpx.Response(429, headers={"retry-after": "172800"})
    factory = lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(lambda _: response))
    kwargs = dict(headers={}, cookie_dict={}, playwright_page=page)
    if platform == "xhs":
        page.request.get.return_value = SimpleNamespace(status=429, headers=response.headers, dispose=AsyncMock())
        action = XiaoHongShuClient(**kwargs).get_share_metadata("a" * 24, "", "")
    elif platform == "dy":
        monkeypatch.setattr("media_platform.douyin.client.make_async_client", factory)
        action = DouYinClient(**kwargs).resolve_short_url("https://example.test/short")
    else:
        monkeypatch.setattr("media_platform.weibo.client.make_async_client", factory)
        action = WeiboClient(**kwargs).get_note_info_by_id("one")
    with pytest.raises(AccountCoolingDown):
        await action
    current = await repo.get_task(tid)
    assert current["requests_used"] == 1 and current["risk_blocked"]
    assert [item["state"] for item in current["risk_events"]] == ["rate_limited"]
    async with repo.sessions() as db:
        assert (await db.get(m.CrawlerAccount, claim["account_id"])).cooldown_until > utcnow() + timedelta(hours=47)


@pytest.mark.asyncio
async def test_media_redirect_charged_and_restriction_stops_before_retry(repo, monkeypatch, tmp_path):
    tid, _ = await start(repo, monkeypatch, enable_media=True)
    item = MediaItem(url="https://example.test/first", media_type=MediaType.IMAGE, content_id="one", stem="001")
    downloader = MediaDownloader("xhs", request_guard=RequestGuard(), base_dir=tmp_path)
    sender = MagicMock(side_effect=[httpx.Response(302, headers={"location": "/second"}), httpx.Response(403)])
    async with httpx.AsyncClient(transport=httpx.MockTransport(sender)) as client:
        with pytest.raises(ctx.BoundaryExit):
            await downloader.download(item, client)
    current = await repo.get_task(tid)
    assert sender.call_count == current["requests_used"] == 2
    assert current["risk_events"][0]["state"] == "access_check"


@pytest.mark.asyncio
async def test_douyin_error_stalled_page_and_comment_failure_preserve_checkpoint(repo, monkeypatch):
    await start(repo, monkeypatch, platform="dy")
    monkeypatch.setattr(config, "KEYWORDS", "bird")
    monkeypatch.setattr(config, "START_PAGE", 1)
    monkeypatch.setattr(config, "CRAWLER_MAX_SLEEP_SEC", 0)
    monkeypatch.setattr(config, "ENABLE_GET_COMMENTS", True)
    crawler = DouYinCrawler()
    page = {"status_code": 0, "has_more": 1, "cursor": 15, "data": [{"aweme_info": {"aweme_id": "one"}}]}
    crawler.dy_client = AsyncMock()
    crawler.dy_client.search_info_by_keyword.side_effect = [{"status_code": 900}, page, page, page]
    crawler.download_media = AsyncMock()
    monkeypatch.setattr("media_platform.douyin.core.douyin_store.update_douyin_aweme", AsyncMock())
    with pytest.raises(DataFetchError):
        await crawler.search()
    crawler.get_comments = AsyncMock(side_effect=RuntimeError("archive failed"))
    with pytest.raises(RuntimeError, match="archive failed"):
        await crawler.search()
    assert await ctx.progress("search") == {}
    crawler.get_comments = AsyncMock()
    with pytest.raises(ctx.BoundaryExit) as caught:
        await crawler.search()
    assert caught.value.outcome == "pagination_stalled"
    assert (await ctx.progress("search"))["offset"] == 15
    crawler.get_comments.assert_awaited_once()


@pytest.mark.asyncio
async def test_weibo_full_text_only_for_truncated_cards(monkeypatch):
    crawler = WeiboCrawler()
    crawler.wb_client = AsyncMock()
    crawler.wb_client.get_note_info_by_id.return_value = {"mblog": {"id": "long", "text": "全文"}}
    cards = [{"mblog": {"id": "ordinary", "text": "短文"}},
             {"mblog": {"id": "long", "isLongText": True, "text": "摘要"}},
             {"mblog": {"id": "embedded", "isLongText": True, "longTextContent": "内嵌"}}]
    monkeypatch.setattr(config, "ENABLE_WEIBO_FULL_TEXT", True)
    result = await crawler.batch_get_notes_full_text(cards)
    assert [item["mblog"]["text"] for item in result] == ["短文", "全文", "内嵌"]
    monkeypatch.setattr(config, "ENABLE_WEIBO_FULL_TEXT", False)
    assert await crawler.batch_get_notes_full_text(cards) == cards
    crawler.wb_client.get_note_info_by_id.assert_awaited_once_with("long")
