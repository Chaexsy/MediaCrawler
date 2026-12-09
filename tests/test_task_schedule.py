"""Fresh run windows, durable intervals and result retention across recurring runs."""

import asyncio
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import text

from api.main import app
from api.schemas.tasks import TaskCreateRequest
from api.services import task_store
from api.services.task_store import TaskRepository
from database import task_mapping as ctx, task_models as m
from media_platform.xhs.search_filters import native_time_filter
from tests.test_task_queue import repo, draft


@pytest.mark.parametrize("interval", [0, 4, 525601, 5.5, True, "60"])
def test_invalid_schedule_interval(interval):
    with pytest.raises(ValueError):
        TaskCreateRequest(platform="xhs", targets=["bird"], schedule_interval_minutes=interval)


@pytest.mark.asyncio
async def test_scheduled_run_anchors_on_claim_and_keeps_deduplication(repo, monkeypatch):
    now = datetime(2026, 12, 6, 8)
    monkeypatch.setattr(task_store, "utcnow", lambda: now)
    task = await draft(repo, targets=["first", "second"], filters={"published_within": "7"}, schedule_interval_minutes=60)
    tid = task["task_id"]
    # Saving a scheduled draft never starts a crawler.
    assert task["started_at"] is None and task["next_run_at"] is None
    assert await repo.enqueue_scheduled() == []
    await repo.action(tid, "start")
    now += timedelta(days=1)
    first = await repo.claim_shard("w1")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", first["lease_token"])
    anchor = now
    stamp = (anchor.replace(tzinfo=timezone.utc) - timedelta(hours=1)).timestamp() * 1000
    assert await ctx.save("xhs", {"note_id": "keep", "title": "saved", "time": stamp})
    await ctx.checkpoint("search", page=14, done=True, native_time="一周内")
    await ctx.checkpoint("target", done=True)
    await repo.finish(first["lease_token"], "completed")
    now += timedelta(minutes=10)
    second = await repo.claim_shard("w2")
    before = await repo.get_task(tid)
    assert before["started_at"] == anchor.isoformat() + "+00:00"
    assert before["run_number"] == 1
    assert native_time_filter(before["filters"], anchor, anchor + timedelta(days=3)) == "一周内"
    await repo.finish(second["lease_token"], "completed")
    assert await repo.enqueue_scheduled() == []
    now += timedelta(hours=2)
    scheduled = await asyncio.gather(repo.enqueue_scheduled(), repo.enqueue_scheduled())
    assert sum(result.count(tid) for result in scheduled) == 1
    pending = await repo.get_task(tid)
    assert pending["status"] == "queued" and pending["started_at"] is None
    assert pending["stored_content_count"] == 1
    assert [s["shard_id"] for s in pending["shards"]] == [s["shard_id"] for s in before["shards"]]
    assert pending["shards"][0]["stored_content_count"] == 1
    # Another queue delay must not consume any of the new relative time window.
    now += timedelta(days=1)
    again = await repo.claim_shard("w1")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", again["lease_token"])
    current = await repo.get_task(tid)
    assert current["run_number"] == 2 and current["started_at"] == now.isoformat() + "+00:00"
    assert datetime.fromisoformat(current["next_run_at"]).replace(tzinfo=None) == now + timedelta(hours=1)
    assert await ctx.progress("search") == {} and await ctx.progress("target") == {}
    assert (await ctx.progress("detail", "keep"))["done"]
    assert not await ctx.save("xhs", {"note_id": "keep", "title": "saved", "time": stamp})
    fresh = now.replace(tzinfo=timezone.utc).timestamp() * 1000
    assert await ctx.save("xhs", {"note_id": "fresh", "time": fresh})
    assert not await ctx.save("xhs", {"note_id": "old", "time": fresh - 8 * 86400000})
    assert (await repo.get_task(tid))["stored_content_count"] == 2


@pytest.mark.asyncio
async def test_pause_recovery_and_stop_suspend_schedule(repo, monkeypatch):
    task = await draft(repo, targets=["one"], schedule_interval_minutes=5)
    tid = task["task_id"]
    await repo.action(tid, "start")
    claim = await repo.claim_shard("w")
    anchor = (await repo.get_task(tid))["started_at"]
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    await ctx.checkpoint("search", page=4)
    await repo.action(tid, "pause")
    await repo.finish(claim["lease_token"], "interrupted")
    assert (await repo.get_task(tid))["next_run_at"] is None
    assert await repo.enqueue_scheduled() == []
    await repo.action(tid, "resume")
    resumed = await repo.claim_shard("w")
    current = await repo.get_task(tid)
    assert resumed["current_page"] == 4 and current["started_at"] == anchor
    assert current["next_run_at"] and current["run_number"] == 1
    await repo.finish(resumed["lease_token"], "completed")
    stopped = await repo.action(tid, "stop")
    assert stopped["status"] == "stopped" and stopped["next_run_at"] is None
    assert await repo.enqueue_scheduled() == []
    await repo.action(tid, "resume")
    assert await repo.claim_shard("w")
    restarted = await repo.get_task(tid)
    assert restarted["run_number"] == 2 and restarted["current_page"] == 1
    assert restarted["next_run_at"]


@pytest.mark.asyncio
async def test_due_schedule_survives_restart_and_does_not_overlap_or_retry_failure(repo):
    task = await draft(repo, targets=["one"], schedule_interval_minutes=5)
    tid = task["task_id"]
    await repo.action(tid, "start")
    claim = await repo.claim_shard("w")
    async with repo.write() as db:
        (await db.get(m.CrawlerTask, tid)).next_run_at = datetime(2020, 1, 1)
    assert await repo.enqueue_scheduled() == []
    await repo.finish(claim["lease_token"], "failed", "needs attention")
    assert await repo.enqueue_scheduled() == []
    await repo.action(tid, "retry")
    retried = await repo.claim_shard("w")
    await repo.finish(retried["lease_token"], "completed")
    other = TaskRepository()
    try:
        assert await other.enqueue_scheduled() == [tid]
        assert await repo.enqueue_scheduled() == []
    finally:
        await other.close()


@pytest.mark.asyncio
async def test_manual_new_run_api_preserves_results_and_rejects_active_run(repo, monkeypatch):
    task = await draft(repo, targets=["one"])
    tid = task["task_id"]
    await repo.action(tid, "start")
    claim = await repo.claim_shard("w")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    assert await ctx.save("xhs", {"note_id": "saved"})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.post(f"/api/tasks/{tid}/run")).status_code == 409
        await repo.finish(claim["lease_token"], "completed")
        result = await client.post(f"/api/tasks/{tid}/run")
        assert result.status_code == 200
        assert result.json()["stored_content_count"] == 1
        assert result.json()["started_at"] is None
        assert (await client.post(f"/api/tasks/{tid}/run")).status_code == 409


@pytest.mark.asyncio
async def test_existing_run_migration_preserves_window_and_defaults_to_manual(repo):
    task = await draft(repo, targets=["one"])
    await repo.action(task["task_id"], "start")
    await repo.claim_shard("w")
    before = await repo.get_task(task["task_id"])
    from alembic import command
    from database.migrate import configuration, upgrade

    async with repo.engine.begin() as connection:
        await connection.run_sync(lambda conn: command.downgrade(configuration(conn), "20261207_note_regions_01"))
        await connection.run_sync(upgrade)
        values = (await connection.execute(text("SELECT run_number, schedule_interval_minutes, next_run_at FROM crawler_tasks"))).one()
        assert values == (1, None, None)
    assert (await repo.get_task(task["task_id"]))["started_at"] == before["started_at"]
