"""Worker management regression coverage, using disposable queue databases."""

import asyncio
from datetime import timedelta

import httpx
import pytest
from sqlalchemy import text

from api.main import app
from api.services.task_store import utcnow
from database import task_models as m
from tests.test_task_queue import repo, draft


@pytest.mark.asyncio
async def test_admission_survives_heartbeats_and_restart(repo):
    await repo.register_worker("w1", "host", 123)
    await repo.set_worker_accepting("w1", False)
    await repo.tick("w1", "worker")
    await repo.register_worker("w1", "host", 456)
    record = await repo.get_worker("w1")
    assert record["online"] and not record["accepting_tasks"]
    assert record["process_id"] == 456 and record["started_at"]
    task = await draft(repo)
    await repo.action(task["task_id"], "start")
    assert await repo.claim_shard("w1") is None
    await repo.set_worker_accepting("w1", True)
    claim = await repo.claim_shard("w1")
    assert claim
    await repo.set_worker_accepting("w1", False)
    assert await repo.tick("w1", "worker", claim["lease_token"]) == ""
    assert (await repo.get_task(task["task_id"]))["status"] == "running"
    record = await repo.get_worker("w1")
    assert record["assignment"]["task_id"] == task["task_id"]
    assert "lease_token" not in str(record)
    await repo.finish(claim["lease_token"], "completed")
    assert await repo.claim_shard("w1") is None
    assert (await repo.get_worker("w1"))["assignment"] is None
    await repo.set_worker_accepting("w1", True)
    assert await repo.claim_shard("w1")


@pytest.mark.asyncio
async def test_one_assignment_per_worker_with_two_slots(repo):
    repo.sqlite = False  # Exercise two-slot allocation against this isolated SQLite fixture.
    for name in ("first", "second"):
        task = await draft(repo, name=name, save_option="db")
        await repo.action(task["task_id"], "start")
    assert await repo.claim_shard("w1")
    assert await repo.claim_shard("w1") is None
    assert await repo.claim_shard("w2")


@pytest.mark.asyncio
async def test_admission_and_claim_share_transaction_lock(repo):
    await repo.register_worker("w1", "host", 1)
    task = await draft(repo)
    await repo.action(task["task_id"], "start")
    claim, _ = await asyncio.gather(
        repo.claim_shard("w1"), repo.set_worker_accepting("w1", False)
    )
    assert not (await repo.get_worker("w1"))["accepting_tasks"]
    if claim:
        await repo.finish(claim["lease_token"], "completed")
    assert await repo.claim_shard("w1") is None


@pytest.mark.asyncio
async def test_worker_api_online_history_and_admission(repo):
    await repo.register_worker("online", "host", 1)
    await repo.register_worker("offline", "host", 2)
    await repo.tick("scheduler", "scheduler")
    async with repo.write() as db:
        (await db.get(m.RuntimeHeartbeat, "offline")).seen_at = utcnow() - timedelta(seconds=26)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get("/api/workers")
        assert response.status_code == 200
        assert [w["instance"] for w in response.json()] == ["online"]
        assert len((await client.get("/api/workers?include_offline=true")).json()) == 2
        for identity in ("missing", "scheduler"):
            assert (await client.get(f"/api/workers/{identity}")).status_code == 404
            assert (
                await client.patch(f"/api/workers/{identity}", json={"accepting_tasks": False})
            ).status_code == 404
        assert (
            await client.patch("/api/workers/offline", json={"accepting_tasks": False})
        ).status_code == 409
        for _ in range(2):
            response = await client.patch(
                "/api/workers/online", json={"accepting_tasks": False}
            )
            assert response.status_code == 200 and not response.json()["accepting_tasks"]
        assert (
            await client.patch("/api/workers/online", json={"accepting_tasks": True})
        ).json()["accepting_tasks"]
        assert (await client.get("/api/workers/offline")).json()["online"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize("action,expected", [("pause", "pausing"), ("stop", "stopping")])
async def test_current_task_controls_are_fenced(repo, action, expected):
    await repo.register_worker("w1", "host", 1)
    first = await draft(repo, targets=["one"])
    second = await draft(repo, targets=["two"])
    await repo.action(first["task_id"], "start")
    claim = await repo.claim_shard("w1")
    payload = {
        "task_id": first["task_id"],
        "shard_id": claim["shard_id"],
        "attempt": claim["attempts"],
        "action": action,
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        for invalid in (
            {"task_id": second["task_id"]},
            {"shard_id": "missing"},
            {"attempt": 999},
        ):
            assert (
                await client.post("/api/workers/w1/task-action", json={**payload, **invalid})
            ).status_code == 409
        assert (await repo.get_task(first["task_id"]))["control_requested"] == ""
        assert (
            await client.post(
                "/api/workers/w1/task-action", json={**payload, "action": "reset"}
            )
        ).status_code == 422
        result = await client.post("/api/workers/w1/task-action", json=payload)
        assert result.status_code == 200 and result.json()["status"] == expected
        await repo.finish(claim["lease_token"], "interrupted")
        await repo.action(first["task_id"], "resume")
        next_claim = await repo.claim_shard("w1")
        assert next_claim["shard_id"] == claim["shard_id"]
        assert (
            await client.post("/api/workers/w1/task-action", json=payload)
        ).status_code == 409
        assert (await repo.get_task(first["task_id"]))["status"] == "running"


@pytest.mark.asyncio
async def test_stale_shard_cannot_receive_worker_action(repo):
    await repo.register_worker("w1", "host", 1)
    task = await draft(repo)
    await repo.action(task["task_id"], "start")
    claim = await repo.claim_shard("w1")
    async with repo.write() as db:
        (await db.get(m.CrawlerTaskShard, claim["shard_id"])).heartbeat_at = (
            utcnow() - timedelta(seconds=26)
        )
    with pytest.raises(ValueError, match="分片已变化"):
        await repo.action(
            task["task_id"],
            "stop",
            worker_assignment=("w1", claim["shard_id"], claim["attempts"]),
        )


@pytest.mark.asyncio
async def test_worker_migration_preserves_existing_rows(tmp_path):
    from alembic import command
    from database.migrate import configuration, upgrade, up_to_date
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine("sqlite+aiosqlite:///" + (tmp_path / "old.db").as_posix())
    async with engine.begin() as conn:
        await conn.run_sync(
            lambda sync: command.upgrade(configuration(sync), "20261128_task_cleanup_01")
        )
        await conn.execute(
            text(
                "INSERT INTO crawler_runtime (instance, role, seen_at) VALUES ('old', 'worker', CURRENT_TIMESTAMP)"
            )
        )
    async with engine.begin() as conn:
        await conn.run_sync(upgrade)
        await conn.run_sync(upgrade)
        assert await conn.run_sync(up_to_date)
        row = (
            await conn.execute(
                text(
                    "SELECT accepting_tasks, started_at FROM crawler_runtime WHERE instance='old'"
                )
            )
        ).one()
        assert row == (1, None)
    await engine.dispose()
