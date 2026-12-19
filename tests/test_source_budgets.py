"""Offline source registration, shared limits, item-level durability and savings accounting."""
from datetime import timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
import pytest_asyncio

import config
from api.main import app
from api.schemas.tasks import SourceRequest
from api.services import account_risk, collection_diagnostics, source_control, task_store
from api.services.task_service import TaskService
from api.services.task_store import utcnow
from database import task_mapping as ctx, task_models as m
from media_platform.xhs import core
from tests.test_task_queue import draft, isolated_queue
from tests.test_task_unlimited import edit_request
from tools.request_guard import RequestGuard, request_purpose


@pytest_asyncio.fixture
async def queue(tmp_path, monkeypatch):
    async with isolated_queue(tmp_path, monkeypatch) as repo:
        yield repo


def permission(ids, **options):
    values = dict(platform="xhs", subject="试验组", application="离线应用", purpose="隔离测试", evidence="本地回放",
        retention="仅本次", display_scope="仅本机", operations=list(source_control.OPERATION_LABELS),
        expires_at=(utcnow() + timedelta(days=10)).replace(tzinfo=timezone.utc),
        daily_budget=100, enabled=True, account_ids=ids)
    return SourceRequest(**{**values, **options})


async def start(queue, monkeypatch, **options):
    task = await draft(queue, **options)
    platform = task["platform"]
    operations = [key for key in source_control.OPERATION_LABELS if key != "metadata" or platform == "xhs"]
    await source_control.save_source(queue, permission(task["account_ids"], platform=platform, operations=operations))
    await queue.action(task["task_id"], "start")
    lease = await queue.claim_shard("local")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", lease["lease_token"])
    return task["task_id"], lease


@pytest.mark.asyncio
async def test_registration_scope_expiry_legacy_and_revocation(queue, monkeypatch):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        task = await draft(queue, schedule_interval_minutes=5)
        assert "尚未绑定" in task["source_block"]
        tid = task["task_id"]
        start_url = f"/api/tasks/{tid}/start"
        assert (await client.post(start_url)).status_code == 409
        aid = task["account_ids"][0]
        legacy = {"platform": "xhs", "keywords": "离线", "account_id": aid}
        assert (await client.post("/api/crawler/start", json=legacy)).status_code == 400
        payload = permission([aid], operations=["search", "login", "detail"]).model_dump(mode="json")
        source = (await client.post("/api/sources", json=payload)).json()
        url = "/api/sources/" + source["source_id"]
        assert (await client.post("/api/sources", json=payload)).status_code == 409
        assert "定时" in (await client.post(start_url)).json()["detail"]
        payload.update(version=1, operations=["login", "detail", "search", "schedule", "comments"],
                       expires_at="2020-01-01T00:00:00Z")
        assert (await client.put(url, json=payload)).status_code == 200
        assert "到期" in (await client.post(start_url)).json()["detail"]
        assert (await client.put(url, json=payload)).status_code == 409
        payload.update(version=2, expires_at=source["expires_at"])
        assert (await client.put(url, json=payload)).status_code == 200
        assert (await client.post("/api/crawler/start", json=legacy)).status_code == 200
        claim = await queue.claim_shard("worker")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
        guard = RequestGuard()
        await guard.before_request("xhs", "search")
        with pytest.raises(ctx.BoundaryExit, match="authorization"):
            await guard.before_request("xhs", "metadata")

        async def revoke(_):
            payload.update(version=3, enabled=False)
            assert (await client.put(url, json=payload)).status_code == 200

        monkeypatch.setattr("tools.request_guard.interruptible_wait", revoke)
        with pytest.raises(ctx.BoundaryExit, match="controlled"):
            await guard.before_request("xhs", "detail")
        await queue.finish(claim["lease_token"], "interrupted")
        status = (await client.get("/api/crawler/status")).json()
        assert status["task_status"] == "paused" and status["status"] == "error"
        assert "停用" in status["blocked_reason"] and status["requests_used"] == 1
        assert (await client.get("/api/sources")).json()[0]["used"] == 1
        assert (await client.get("/api/diagnostics")).status_code == 200


@pytest.mark.asyncio
async def test_group_risk_follows_all_aliases_and_keeps_unrelated_work(queue):
    tasks = [await draft(queue, targets=[str(i)]) for i in range(3)]
    ids = [task["account_ids"][0] for task in tasks]
    await source_control.save_source(queue, permission(ids[:2]))
    await source_control.save_source(queue, permission(ids[2:], subject="独立组"))
    for task in tasks:
        await queue.action(task["task_id"], "start")
    event = await account_risk.record(queue, ids[0], "restricted", "离线模拟")
    restricted = await account_risk.events(queue, ids[0])
    assert {r["task_id"] for r in restricted[0]["affected_tasks"]} == {t["task_id"] for t in tasks[:2]}
    assert (await queue.claim_shard("other"))["account_id"] == ids[2]
    assert (await queue.get_task(tasks[1]["task_id"]))["status"] == "paused"
    with pytest.raises(ValueError, match="风险"):
        await queue.action(tasks[1]["task_id"], "resume")
    newer = await draft(queue, account_ids=[ids[1]])
    with pytest.raises(ValueError, match="风险"):
        await queue.action(newer["task_id"], "start")
    await account_risk.resolve(queue, ids[0], "已核实", event_id=event)
    assert (await queue.get_task(tasks[1]["task_id"]))["status"] == "paused"


@pytest.mark.asyncio
async def test_scheduled_overdue_alert_then_expired_grant_preserves_last_page(queue, monkeypatch):
    tid, claim = await start(queue, monkeypatch, targets=["定时"], schedule_interval_minutes=5)
    await ctx.checkpoint("search", page=3, completed_page=2, done=True)
    await queue.finish(claim["lease_token"], "completed")
    async with queue.write() as db:
        task = await db.get(m.CrawlerTask, tid)
        task.next_run_at = utcnow() - timedelta(minutes=6)
        account = await db.get(m.CrawlerAccount, claim["account_id"])
        (await db.get(m.CrawlerSource, account.source_id)).expires_at = utcnow() - timedelta(seconds=2)
    alerts = (await collection_diagnostics.overview(queue))["alerts"]
    assert [a["code"] for a in alerts if a.get("task_id") == tid] == ["overdue"]
    assert await queue.enqueue_scheduled() == []
    paused = await queue.get_task(tid)
    assert paused["status"] == "paused" and paused["error_code"] == "authorization"
    assert paused["current_page"] == 3 and paused["last_page_at"] and not paused["next_run_at"]


@pytest.mark.asyncio
async def test_reset_keeps_day_charge_and_separates_historical_usage(queue, monkeypatch):
    tid, claim = await start(queue, monkeypatch, targets=["预算"])
    await RequestGuard().before_request("xhs", "search")
    await queue.finish(claim["lease_token"], "completed")
    await queue.action(tid, "reset")
    from api.services.task_deletion import cleanup_artifacts
    await cleanup_artifacts(queue)
    await queue.action(tid, "start")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", (await queue.claim_shard("again"))["lease_token"])
    await RequestGuard().before_request("xhs", "detail")
    for run, purpose in ((1, "search"), (2, "detail")):
        item, = (await collection_diagnostics.task_usage(queue, tid, run))["items"]
        assert item["purpose"] == purpose and item["attempts"] == 1
    assert (await source_control.list_sources(queue))[0]["used"] == 2


@pytest.mark.asyncio
async def test_request_accounting_survives_new_task_restart_midnight_and_edits(queue, monkeypatch):
    first, second = [await draft(queue, targets=[str(i)]) for i in range(2)]
    ids = first["account_ids"] + second["account_ids"]
    source = await source_control.save_source(queue, permission(ids, daily_budget=1))
    for task in (first, second):
        await queue.action(task["task_id"], "start")
    claim = await queue.claim_shard("first")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    guard = RequestGuard()
    await guard.before_request("xhs", "search")
    await guard.received()
    with pytest.raises(ctx.BoundaryExit, match="source_budget"):
        await guard.before_request("xhs", "search")
    await queue.finish(claim["lease_token"], "completed")
    other = task_store.TaskRepository()
    try:
        assert await other.claim_shard("second") is None
        paused = await other.get_task(second["task_id"])
        assert paused["error_code"] == "source_budget" and paused["status"] == "paused"
        edited = await source_control.save_source(other, permission(ids, version=1, daily_budget=1), source["source_id"])
        assert edited["used"] == 1
        assert source_control.billing_day(utcnow().replace(hour=15, minute=59)) != source_control.billing_day(utcnow().replace(hour=16))
        async with other.write() as db:
            (await db.get(m.CrawlerSource, source["source_id"])).budget_day = "2020-01-01"
        await other.action(second["task_id"], "resume")
        claim = await other.claim_shard("second")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
        await guard.before_request("xhs", "detail")
        assert (await source_control.list_sources(other))[0]["used"] == 1
        stats = (await collection_diagnostics.task_usage(other, first["task_id"], 1))["items"][0]
        assert stats["purpose"] == "search" and stats["attempts"] == stats["responses"] == 1
    finally:
        await other.close()


def page_replay(monkeypatch, ids):
    monkeypatch.setattr(config, "KEYWORDS", "回放")
    monkeypatch.setattr(config, "SORT_TYPE", "general")
    monkeypatch.setattr(config, "ENABLE_GET_MEDIA", False)
    monkeypatch.setattr(config, "CRAWLER_MAX_SLEEP_SEC", 0)
    crawler = MagicMock()
    crawler.xhs_client.get_note_by_keyword = AsyncMock(return_value={"items": [{"id": i} for i in ids], "has_more": False})
    crawler.download_media = AsyncMock()
    crawler.batch_get_note_comments = AsyncMock()
    crawler.get_note_detail_async_task = AsyncMock(side_effect=lambda note_id, **_: {"note_id": note_id})

    async def save(note):
        return await ctx.save("xhs", note)

    monkeypatch.setattr(core.xhs_store, "update_xhs_note", save)
    return crawler


@pytest.mark.asyncio
async def test_partial_page_is_durable_and_replay_stops_at_quota(queue, monkeypatch):
    tid, lease = await start(queue, monkeypatch, content_limit=20, savings_mode="apply")
    ids = [str(x) for x in range(20)]
    crawler = page_replay(monkeypatch, ids)
    crawler.get_note_detail_async_task.side_effect = [{"note_id": i} for i in ids[:-1]] + [core.DataFetchError("20")]
    with pytest.raises(core.DataFetchError):
        await core.XiaoHongShuCrawler.search(crawler)
    assert (await queue.get_task(tid))["stored_content_count"] == 19
    assert not (await ctx.progress("search")).get("done")
    await queue.finish(lease["lease_token"], "failed", "第20条失败")
    await queue.action(tid, "retry")
    resumed = await queue.claim_shard("retry")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", resumed["lease_token"])
    crawler = page_replay(monkeypatch, ids + ["extra"])
    await core.XiaoHongShuCrawler.search(crawler)
    crawler.get_note_detail_async_task.assert_awaited_once()
    assert (await queue.get_task(tid))["content_count"] == 20 and (await ctx.progress("search"))["done"]


@pytest.mark.asyncio
@pytest.mark.parametrize("mode, calls", [("observe", 4), ("apply", 1)])
async def test_page_lookup_prior_shard_same_page_next_round(queue, monkeypatch, mode, calls):
    tid, first = await start(queue, monkeypatch, savings_mode=mode)
    for identity in ("a", "b"):
        await ctx.save("xhs", {"note_id": identity})
    await queue.finish(first["lease_token"], "completed")
    second = await queue.claim_shard("second")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", second["lease_token"])
    crawler = page_replay(monkeypatch, ["a", "b", "c", "c"])
    await core.XiaoHongShuCrawler.search(crawler)
    assert crawler.get_note_detail_async_task.await_count == calls
    assert crawler.batch_get_note_comments.await_args.args[0] == ["a", "b", "c"]
    saved = await queue.get_task(tid)
    assert [s["stored_content_count"] for s in saved["shards"]] == [2, 1]
    stat = (await collection_diagnostics.task_usage(queue, tid, 1))["items"][0]
    assert stat["skipped"] == (3 if mode == "apply" else 0)
    assert stat["would_skip"] == (3 if mode == "observe" else 0)
    await queue.finish(second["lease_token"], "completed")
    await queue.action(tid, "run")
    third = await queue.claim_shard("third")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", third["lease_token"])
    again = page_replay(monkeypatch, ["c"])
    await core.XiaoHongShuCrawler.search(again)
    assert again.get_note_detail_async_task.await_count == int(mode == "observe")
    assert (await queue.get_task(tid))["content_count"] == 3


@pytest.mark.asyncio
async def test_metadata_outcomes_cutoff_and_operator_reset(queue, monkeypatch):
    tid, lease = await start(queue, monkeypatch, savings_mode="apply")
    assert not await ctx.allow_metadata({"location": "已知地点"}, False)
    await ctx.metadata_result(matched=True, new_place=True, new_ip=True)
    for i in range(20):
        assert await ctx.allow_metadata({}, True)
        await ctx.metadata_result(matched=True, new_place=False, new_ip=i < 4)
    assert not await ctx.allow_metadata({}, True)
    source = (await source_control.list_sources(queue))[0]
    assert source["metadata_paused"]
    assert "metadata_paused" in [a["code"] for a in (await collection_diagnostics.overview(queue))["alerts"]]
    stat = (await collection_diagnostics.task_usage(queue, tid, None))["items"][0]
    assert (stat["new_place"], stat["ip_only"], stat["no_gain"], stat["skipped"]) == (1, 4, 16, 2)
    await source_control.save_source(queue, permission([lease["account_id"]], version=1, reset_metadata=True), source["source_id"])
    assert await ctx.allow_metadata({}, True)


@pytest.mark.asyncio
@pytest.mark.parametrize("platform,key", [("xhs", "note_id"), ("dy", "aweme_id"), ("wb", "note_id")])
async def test_comment_caps_include_replies_and_reset_only_on_new_run(queue, monkeypatch, platform, key):
    tid, lease = await start(queue, monkeypatch, platform=platform, targets=["one"], comment_limit=5,
                             comment_per_round=3, comment_per_post=2)
    for identity in ("a", "b"):
        assert await ctx.save(platform, {key: identity})

    async def comment(post, identity):
        return await ctx.save(platform, {key: post, "comment_id": identity, "parent_comment_id": 1}, True)

    assert await comment("a", "1") and await comment("a", "2")
    assert await ctx.full("comment", "a") and not await comment("a", "3")
    assert await comment("b", "3") and not await comment("b", "4")
    await queue.action(tid, "pause")
    await queue.finish(lease["lease_token"], "interrupted")
    before = await queue.get_task(tid)
    after = await TaskService(queue).update(tid, edit_request(before, comment_per_post=3))
    assert after["round_comments"] == 3 and after["shards"][0]["shard_id"] == lease["shard_id"]
    await queue.action(tid, "run")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", (await queue.claim_shard("new"))["lease_token"])
    assert await comment("a", "4") and await comment("a", "5") and not await comment("b", "6")
    assert (await queue.get_task(tid))["round_comments"] == 2


@pytest.mark.parametrize("platform,path,operation", [
    ("dy", "/aweme/v1/web/comment/list/reply/", "sub_comments"), ("xhs", "/api/sns/web/v1/feed", "detail"),
    ("wb", "/api/container/getIndex?value=1", "creator"), ("wb", "/api/container/getIndex?page_type=searchall", "search"),
    ("xhs", "/api/sns/web/v2/comment/sub/page", "sub_comments"), ("dy", "/aweme/v1/web/general/search/single/", "search"),
])
def test_operation_classification(platform, path, operation):
    assert request_purpose(platform, "https://example.test" + path) == operation
