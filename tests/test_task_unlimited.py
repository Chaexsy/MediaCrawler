"""Unlimited task quotas, safe quota edits and replay of a truncated search page."""

from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from api.main import app
from api.schemas.tasks import TaskUpdateRequest
from api.services.task_service import TaskService
from database import task_mapping as ctx
from tests.test_task_queue import repo, draft, seed_account


def edit_request(task, **changes):
    values = {
        key: task[key]
        for key in (
            "name", "platform", "crawler_type", "login_type", "targets",
            "account_ids", "filters", "proxy_pool_id", "recovery_policy", "save_option",
        )
    }
    values.update(task["storage"])
    values.update(
        expected_fingerprint=task["config_fingerprint"],
        content_limit=task["total_quota"],
        comment_limit=task["total_comment_quota"],
    )
    return TaskUpdateRequest(**{**values, **changes})


@pytest.mark.asyncio
@pytest.mark.parametrize("quota", [{}, {"content_limit": None}])
async def test_unlimited_default_exceeds_fifteen_across_keywords(repo, monkeypatch, quota):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.post("/api/tasks", json={
            "account_ids": [await seed_account(repo)],
            "name": "不限量", "platform": "xhs", "targets": ["first", "second"], **quota,
        })
        assert response.status_code == 201
        task = response.json()
    assert task["total_quota"] is None and task["status"] == "draft"
    assert await repo.claim_shard("idle") is None
    await repo.action(task["task_id"], "start")
    for index in range(2):
        claim = await repo.claim_shard("worker")
        assert claim["account_id"] == task["account_ids"][0]
        monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
        for item in range(20):
            assert await ctx.save("xhs", {"note_id": f"{index}-{item}"})
        assert not await ctx.save("xhs", {"note_id": "0-0"})
        assert not await ctx.full("content")
        await repo.finish(claim["lease_token"], "completed")
    result = await repo.get_task(task["task_id"])
    assert result["status"] == "completed"
    assert result["content_count"] == result["stored_content_count"] == 40
    assert [s["stored_content_count"] for s in result["shards"]] == [20, 20]


@pytest.mark.asyncio
@pytest.mark.parametrize("new_limit", [None, 25])
@pytest.mark.parametrize("legacy_skips", [False, True])
async def test_extend_reached_quota_preserves_attribution_and_replays_page(
    repo, monkeypatch, new_limit, legacy_skips,
):
    import config
    from media_platform.xhs import core

    task = await draft(repo, content_limit=15)
    tid = task["task_id"]
    await repo.action(tid, "start")
    first = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", first["lease_token"])
    monkeypatch.setattr(config, "KEYWORDS", first["target"])
    monkeypatch.setattr(config, "START_PAGE", 1)
    monkeypatch.setattr(config, "CRAWLER_MAX_SLEEP_SEC", 0)
    monkeypatch.setattr(config, "SORT_TYPE", "general")
    monkeypatch.setattr(config, "XHS_NOTE_TYPE", 0, raising=False)
    crawler = MagicMock()
    crawler.xhs_client.get_note_by_keyword = AsyncMock()
    crawler.get_note_detail_async_task = AsyncMock(side_effect=lambda note_id, **kw: {"note_id": note_id})
    crawler.download_media = AsyncMock()
    crawler.batch_get_note_comments = AsyncMock()
    async def save_note(note):
        return await ctx.save("xhs", note)

    monkeypatch.setattr(core.xhs_store, "update_xhs_note", AsyncMock(side_effect=save_note))
    page_one = {"items": [{"id": str(i)} for i in range(20)], "has_more": True}
    crawler.xhs_client.get_note_by_keyword.return_value = page_one
    await core.XiaoHongShuCrawler.search(crawler)
    assert await ctx.full("content")
    assert (await ctx.progress("search"))["page"] == 2
    await ctx.checkpoint("target", done=True)
    await ctx.checkpoint("comments", "0", cursor="retained-comment-cursor")
    await repo.finish(first["lease_token"], "completed")
    assert await repo.claim_shard("worker") is None
    before = await repo.get_task(tid)
    if legacy_skips:
        async with repo.write() as db:
            (await repo.shards(db, tid))[1].status = "completed"

    request = edit_request(before, content_limit=new_limit)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.patch(f"/api/tasks/{tid}", json=request.model_dump(mode="json"))
        assert response.status_code == 200
        edited = response.json()
        assert (await client.patch(f"/api/tasks/{tid}", json=request.model_dump(mode="json"))).status_code == 409
    assert edited["total_quota"] == new_limit and edited["status"] == "paused"
    assert edited["started_at"] == before["started_at"]
    assert edited["content_count"] == edited["stored_content_count"] == 15
    assert edited["unassigned_stored_content_count"] == 0
    assert [s["shard_id"] for s in edited["shards"]] == [s["shard_id"] for s in before["shards"]]
    assert [s["stored_content_count"] for s in edited["shards"]] == [15, 0]
    assert all(s["status"] == "paused" and s["current_page"] == 1 for s in edited["shards"])
    assert await repo.claim_shard("worker") is None
    await repo.action(tid, "resume")
    replay = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", replay["lease_token"])
    assert await ctx.progress("target") == {}
    assert await ctx.progress("search") == {}
    assert (await ctx.progress("detail", "0"))["done"]
    assert (await ctx.progress("comments", "0"))["cursor"] == "retained-comment-cursor"
    crawler.xhs_client.get_note_by_keyword.reset_mock()
    crawler.xhs_client.get_note_by_keyword.side_effect = [
        page_one, {"items": [{"id": "20"}, {"id": "21"}], "has_more": False},
    ]
    await core.XiaoHongShuCrawler.search(crawler)
    assert [call.kwargs["page"] for call in crawler.xhs_client.get_note_by_keyword.await_args_list] == [1, 2]
    assert (await repo.get_task(tid))["content_count"] == 22
    await repo.finish(replay["lease_token"], "completed")
    second = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", second["lease_token"])
    assert second["account_id"] == first["account_id"]
    assert not await ctx.save("xhs", {"note_id": "0"})
    assert await ctx.save("xhs", {"note_id": "next-keyword"})
    await repo.finish(second["lease_token"], "completed")
    assert [s["stored_content_count"] for s in (await repo.get_task(tid))["shards"]] == [22, 1]


@pytest.mark.asyncio
async def test_quota_edit_before_cap_preserves_checkpoint_and_state(repo, monkeypatch):
    task = await draft(repo, content_limit=50)
    tid = task["task_id"]
    await repo.action(tid, "start")
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    assert await ctx.save("xhs", {"note_id": "one"})
    await ctx.checkpoint("search", page=7, search_id="same-search")
    await repo.action(tid, "pause")
    await repo.finish(claim["lease_token"], "interrupted")
    before = await repo.get_task(tid)
    updated = await TaskService(repo).update(tid, edit_request(before, content_limit=None))
    assert updated["status"] == "paused" and updated["total_quota"] is None
    assert updated["shards"] == before["shards"]
    assert updated["started_at"] == before["started_at"]
    await repo.action(tid, "resume")
    resumed = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", resumed["lease_token"])
    assert (await ctx.progress("search")) == {"page": 7, "search_id": "same-search"}


@pytest.mark.asyncio
async def test_unlimited_draft_edit_and_low_explicit_limit_validation(repo, monkeypatch):
    task = await draft(repo, content_limit=15)
    edited = await TaskService(repo).update(task["task_id"], edit_request(task, content_limit=None))
    assert edited["status"] == "draft" and edited["shards"] == task["shards"]
    assert await repo.claim_shard("worker") is None
    await repo.action(task["task_id"], "start")
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    for i in range(2):
        assert await ctx.save("xhs", {"note_id": str(i)})
    await repo.action(task["task_id"], "stop")
    await repo.finish(claim["lease_token"], "interrupted")
    stopped = await repo.get_task(task["task_id"])
    with pytest.raises(ValueError, match="配额"):
        await TaskService(repo).update(task["task_id"], edit_request(stopped, content_limit=1))
