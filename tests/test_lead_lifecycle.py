"""Offline regression cases for cross-task admission, revisions and per-query accounting."""
import time
from unittest.mock import AsyncMock

import httpx
import pytest
from sqlalchemy import select

import config
from api.main import app
from api.services import collection_diagnostics, lead_review, source_control, task_results
from database import lead_state, task_mapping as ctx
from database.models import XhsNote
from media_platform.xhs import core
from media_platform.weibo.core import WeiboCrawler
from media_platform.douyin.core import DouYinCrawler
from tests.test_source_budgets import page_replay, permission, queue, start
from tests.test_task_queue import draft
from tools.request_guard import RequestGuard


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["dy", "wb"])
@pytest.mark.parametrize("limit", [1, 2])
async def test_page_reuse_keeps_discovery_order_and_skips_only_valid_details(queue, monkeypatch, platform, limit):
    _, lease = await start(queue, monkeypatch, platform=platform, targets=["第一批"])
    model, _, key = ctx.TABLES[platform]
    field = "content" if platform == "wb" else "desc"
    await ctx.save(platform, {key: "111", field: "完整正文"})
    await queue.finish(lease["lease_token"], "completed")
    tid, _ = await another(queue, monkeypatch, lease["account_id"], platform=platform, content_limit=limit,
                           crawler_type="creator" if platform == "dy" else "search")
    monkeypatch.setattr(config, "ENABLE_GET_MEDIA", False)
    monkeypatch.setattr(config, "ENABLE_WEIBO_FULL_TEXT", True)
    monkeypatch.setattr(config, "ENABLE_GET_COMMENTS", False)
    monkeypatch.setattr(config, "SAVE_DATA_OPTION", "sqlite")
    if platform == "dy":
        crawler = DouYinCrawler()
        crawler.get_aweme_detail = AsyncMock(return_value={"aweme_id": "222", "desc": "新内容"})
        await crawler.fetch_creator_video_detail([{"aweme_id": "222"}, {"aweme_id": "111"}])
        crawler.get_aweme_detail.assert_awaited_once()
    else:
        crawler = WeiboCrawler()
        crawler.wb_client = AsyncMock()
        await crawler.save_page([{"mblog": {"id": k, "text": text, "isLongText": k == "111",
            "created_at": "Mon Dec 01 14:17:20 +0800 2025"}} for k, text in (("222", "新内容"), ("111", "摘要"))])
        crawler.wb_client.get_note_info_by_id.assert_not_awaited()
    results = await task_results.results(queue, task_results.statement(platform, "content", tid)[0], 10, 0)
    assert [r[key] for r in results["items"]] == ["222", "111"][:limit]
    async with queue.sessions() as db:
        assert getattr(await db.get(model, 1), field) == "完整正文"


@pytest.mark.asyncio
async def test_delete_then_reinsert_has_independent_review_history(queue, monkeypatch):
    from api.services.task_deletion import cleanup_artifacts, remove
    tid, lease = await start(queue, monkeypatch, targets=["第一批"])
    await ctx.save("xhs", {"note_id": "old", "desc": "旧帖"})
    await queue.finish(lease["lease_token"], "completed")
    await remove(queue, tid, delete_results=True)
    await cleanup_artifacts(queue)
    await another(queue, monkeypatch, lease["account_id"])
    assert await ctx.save("xhs", {"note_id": "new", "desc": "新帖"})
    async with queue.sessions() as db:
        row = await db.scalar(select(XhsNote))
    history = await lead_review.history(queue, "xhs", row.id)
    assert history["version"] == len(history["items"]) == 1


async def another(queue, monkeypatch, aid, **options):
    task = await draft(queue, account_ids=[aid], targets=["收留"], savings_mode="apply", **options)
    await queue.action(task["task_id"], "start")
    claim = await queue.claim_shard("next")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    return task["task_id"], claim


@pytest.mark.asyncio
async def test_cross_task_replay_applies_current_filters_quota_and_keeps_owner(queue, monkeypatch):
    first, claim = await start(queue, monkeypatch, targets=["捡到"])
    for key, city in (("a", "上海"), ("b", "杭州"), ("c", "杭州")):
        await ctx.save("xhs", {"note_id": key, "desc": city + "救助玄凤", "source_keyword": "捡到"})
    await queue.finish(claim["lease_token"], "completed")
    tid, _ = await another(queue, monkeypatch, claim["account_id"], filters={"city": "杭州"}, content_limit=1)
    crawler = page_replay(monkeypatch, ["a", "b", "c"])
    await core.XiaoHongShuCrawler.search(crawler)
    crawler.get_note_detail_async_task.assert_not_called()
    result = await task_results.results(queue, task_results.statement("xhs", "content", tid)[0], 10, 0)
    row, = result["items"]
    assert (row["note_id"], row["source_keyword"], row["content_version"]) == ("b", "捡到", 1)
    assert "observed_source" not in row
    assert (await queue.get_task(first))["content_count"] == 3
    assert (await queue.get_task(tid))["content_count"] == 1
    stat, = (await lead_review.keyword_yield(queue, tid))["items"]
    assert (stat["candidates"], stat["admitted"], stat["new"], stat["reused"], stat["verified"]) == (3, 1, 1, 2, 0)
    assert (await collection_diagnostics.task_usage(queue, tid, 1))["items"][0]["skipped"] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["outside", "expired", "grant_change", "withdrawn", "legacy", "media", "incomplete"])
async def test_cache_scope_and_validity(queue, monkeypatch, case):
    tid, lease = await start(queue, monkeypatch, targets=["临时照顾"])
    aid = lease["account_id"]
    if case == "legacy":
        async with queue.write() as db:
            db.add(XhsNote(note_id="a", desc="旧帖"))
    else:
        item = {"note_id": "a", "desc": "杭州小鸟", "_complete": case != "incomplete"}
        if case == "expired":
            item["_observed_us"] = time.time_ns() // 1000 - lead_state.FRESH_US
        await ctx.save("xhs", item)
    await queue.finish(lease["lease_token"], "completed")
    if case == "outside":
        other = await draft(queue, targets=["新授权"])
        aid = other["account_ids"][0]
        await source_control.save_source(queue, permission([aid], subject="独立许可"))
    if case == "grant_change":
        source, = await source_control.list_sources(queue)
        await source_control.save_source(queue, permission([aid], version=1), source["source_id"])
    if case == "withdrawn":
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            assert (await client.post("/api/leads/xhs/1/review", json={
                "version": 1, "reason": "原帖已撤回", "status": "withdrawn"})).status_code == 200
    tid, _ = await another(queue, monkeypatch, aid, enable_media=case == "media")
    crawler = page_replay(monkeypatch, ["a"])
    monkeypatch.setattr(config, "ENABLE_GET_MEDIA", case == "media")
    await core.XiaoHongShuCrawler.search(crawler)
    assert crawler.get_note_detail_async_task.await_count == int(case not in ("withdrawn", "media"))
    assert (await queue.get_task(tid))["content_count"] == int(case != "withdrawn")


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["xhs", "dy", "wb"])
async def test_revision_timestamp_replay_review_and_withdrawal(queue, monkeypatch, platform):
    tid, _ = await start(queue, monkeypatch, platform=platform)
    model, _, key = ctx.TABLES[platform]
    field = "content" if platform == "wb" else "desc"
    now = time.time_ns() // 1000
    item = {key: "123", field: "西湖暂养", "_observed_us": now}
    assert await ctx.save(platform, item)
    async with queue.sessions() as db:
        row = await db.scalar(select(model))
        original_tick = row.last_modify_ts
        result_id = row.id
    await ctx.save(platform, {**item, "liked_count": 5, "_observed_us": now + 1})
    async with queue.sessions() as db:
        row = await db.get(model, result_id)
        assert row.last_modify_ts == original_tick and row.content_version == 1 and row.observed_us == now + 1
    await ctx.save(platform, {**item, field: "已找到失主", "_observed_us": now + 3})
    await ctx.save(platform, {**item, "withdrawn": True, "_observed_us": now + 2})
    async with queue.sessions() as db:
        row = await db.get(model, result_id)
        assert (row.content_version, row.lead_status, getattr(row, field)) == (2, "review", "已找到失主")
        assert row.last_modify_ts > original_tick and not row.withdrawn
    path = f"/api/leads/{platform}/{result_id}"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        decision = {"version": 2, "status": "resolved", "reason": "已核对交还记录"}
        assert (await client.post(path + "/review", json=decision)).json()["version"] == 3
        assert (await client.post(path + "/review", json=decision)).status_code == 409
        await ctx.save(platform, {**item, "withdrawn": True, "_observed_us": now + 4})
        await ctx.save(platform, {**item, "_observed_us": now + 5})
        history = (await client.get(path + "/history")).json()
        assert [h["status"] for h in history["items"]] == ["withdrawn", "resolved", "review", "pending"]
    assert (await queue.get_task(tid))["content_count"] == 1


@pytest.mark.asyncio
async def test_overlapping_groups_and_only_reviewed_leads_count(queue, monkeypatch):
    groups = [{"terms": ["捡到", "收留"], "operator": "any"}, {"terms": ["白团子"], "operator": "any"}]
    tid, lease = await start(queue, monkeypatch, filters={"keyword_groups": groups})
    for index, ids in enumerate((("a", "b"), ("b",), ("a", "c"))):
        if index:
            lease = await queue.claim_shard(f"next{index}")
            monkeypatch.setenv("MEDIACRAWLER_LEASE", lease["lease_token"])
        await RequestGuard().before_request("xhs", "search")
        for key in ids:
            await ctx.save("xhs", {"note_id": key, "desc": "正文", "source_keyword": lease["target"]})
        await queue.finish(lease["lease_token"], "completed")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        await client.post("/api/leads/xhs/2/review", json={"version": 1, "status": "verified", "reason": "有现场证据"})
        stats = (await client.get(f"/api/tasks/{tid}/keyword-yield")).json()["items"]
        first = next(s for s in stats if s["label"] == "第 1 组")
        assert (first["exclusive"], first["shared"], first["verified"], first["exclusive_verified"]) == (1, 1, 1, 1)
        assert first["requests_per_verified"] == 2 and first["new"] == 2
        assert next(s for s in stats if s["label"] == "白团子")["new"] == 1
        records = await client.get(f"/api/tasks/{tid}/results", params={"keyword": "收留"})
        assert [r["note_id"] for r in records.json()["items"]] == ["b"]


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["xhs", "dy", "wb"])
async def test_status_refresh_spends_one_shared_slot_and_never_reopens_resolved(queue, monkeypatch, platform):
    tid, lease = await start(queue, monkeypatch, platform=platform, targets=["旧帖"], savings_mode="apply", refresh_budget=1)
    model, _, key = ctx.TABLES[platform]
    field = "content" if platform == "wb" else "desc"
    for identity in ("a", "b", "c"):
        await ctx.save(platform, {key: identity, field: "捡到", "_observed_us": time.time_ns() // 1000 - lead_state.FRESH_US})
    async with queue.write() as db:
        (await db.get(model, 3)).lead_status = "resolved"
    await queue.finish(lease["lease_token"], "completed")
    await queue.action(tid, "run")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", (await queue.claim_shard("refresh"))["lease_token"])
    requested = []

    async def fetch(note_id, **kwargs):
        await RequestGuard().before_request(platform, "detail")
        requested.append(note_id)
        if platform == "wb":
            return {"mblog": {"id": note_id, "content": "已认领"}}
        return {key: note_id, field: "已认领"}

    async def store(result):
        if platform == "wb":
            result = {"note_id": result["mblog"]["id"], **result["mblog"]}
        await ctx.save(platform, result)

    if platform == "xhs":
        crawler = page_replay(monkeypatch, ["a", "b", "c"])
        crawler.get_note_detail_async_task = AsyncMock(side_effect=fetch)
        await core.XiaoHongShuCrawler.search(crawler)
    else:
        await ctx.refresh_existing(platform, fetch, store)
        await ctx.refresh_existing(platform, fetch, store)
    task = await queue.get_task(tid)
    assert len(requested) == 1 and "c" not in requested
    assert task["refresh_used"] == task["requests_used"] == 1 and task["content_count"] == 3
    assert (await source_control.list_sources(queue))[0]["used"] == 1
    async with queue.sessions() as db:
        assert (await db.scalar(select(model).where(getattr(model, key) == requested[0]))).lead_status == "review"
    with pytest.raises(lead_state.RefreshExhausted):
        token = lead_state.refreshing.set(True)
        try:
            await RequestGuard().before_request(platform, "detail")
        finally:
            lead_state.refreshing.reset(token)
