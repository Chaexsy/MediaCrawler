"""Optional MySQL contention test. Use an isolated, migrated QA database."""

import asyncio
import os
import sys
from uuid import uuid4
import pytest
from api.services.task_store import TaskRepository
from api.services.task_service import TaskService
from api.schemas.tasks import TaskCreateRequest


@pytest.mark.asyncio
@pytest.mark.skipif(os.getenv("MEDIACRAWLER_RUN_MYSQL_QA") != "1", reason="requires a disposable MySQL fixture")
async def test_mysql_account_switch_race_and_persistent_risk():
    from api.schemas.tasks import SwitchAccountRequest
    from api.services.account_switch import switch_account
    from api.services import account_risk
    from database import task_models as m
    first, second = TaskRepository(), TaskRepository()
    try:
        task = await TaskService(first).create(TaskCreateRequest(platform="xhs", targets=["switch-a", "switch-b"]))
        task = await first.action(task["task_id"], "pause")
        async with first.write() as db:
            accounts = [first.new_account("Switch QA", "xhs", "qrcode") for _ in range(2)]
            db.add_all(accounts)
        requests = [SwitchAccountRequest(account_id=a.account_id, request_id=uuid4(),
            expected_fingerprint=task["config_fingerprint"], expected_checkpoint_version=task["checkpoint_version"]) for a in accounts]
        results = await asyncio.gather(switch_account(first, task["task_id"], requests[0]),
            switch_account(second, task["task_id"], requests[1]), return_exceptions=True)
        assert sum(isinstance(r, ValueError) for r in results) == 1
        winner = next(i for i, r in enumerate(results) if isinstance(r, dict))
        assert await switch_account(second, task["task_id"], requests[winner]) == results[winner]
        aid = accounts[winner].account_id
        event = await account_risk.record(first, aid, "restricted", "QA restriction")
        assert (await second.get_task(task["task_id"]))["risk_blocked"]
        with pytest.raises(ValueError, match="风险"):
            await second.action(task["task_id"], "resume")
        await account_risk.resolve(second, aid, "QA reviewed", event_id=event)
        assert not (await first.get_task(task["task_id"]))["risk_blocked"]
        assert (await first.get_task(task["task_id"]))["status"] == "paused"
    finally:
        await first.close()
        await second.close()


@pytest.mark.asyncio
@pytest.mark.skipif(os.getenv("MEDIACRAWLER_RUN_MYSQL_QA") != "1", reason="requires a disposable MySQL fixture")
async def test_mysql_shared_account_is_exclusive_across_tasks():
    first, second = TaskRepository(), TaskRepository()
    try:
        a = await TaskService(first).create(TaskCreateRequest(platform="xhs", targets=["exclusive-a"]))
        b = await TaskService(first).create(TaskCreateRequest(platform="xhs", targets=["exclusive-b"], account_ids=a["account_ids"]))
        await first.action(a["task_id"], "start")
        await first.action(b["task_id"], "start")
        claims = await asyncio.gather(first.claim_shard("exclusive-1"), second.claim_shard("exclusive-2"))
        active = [claim for claim in claims if claim]
        assert len(active) == 1
        await first.action(a["task_id"], "pause")
        await first.action(b["task_id"], "pause")
        await first.finish(active[0]["lease_token"], "interrupted")
    finally:
        await first.close()
        await second.close()


@pytest.mark.asyncio
@pytest.mark.skipif(
    os.getenv("MEDIACRAWLER_RUN_MYSQL_QA") != "1", reason="requires a disposable MySQL fixture"
)
async def test_mysql_schedulers_queue_only_one_fresh_run():
    from datetime import datetime
    from database import task_models as m

    repo, other = TaskRepository(), TaskRepository()
    try:
        task = await TaskService(repo).create(TaskCreateRequest(
            platform="xhs", targets=["schedule"], schedule_interval_minutes=60,
            filters={"published_within": "7"},
        ))
        tid = task["task_id"]
        await repo.action(tid, "start")
        claim = await repo.claim_shard("scheduled-worker")
        await repo.finish(claim["lease_token"], "completed")
        async with repo.write() as db:
            (await db.get(m.CrawlerTask, tid)).next_run_at = datetime(2020, 1, 1)
        results = await asyncio.gather(repo.enqueue_scheduled(), other.enqueue_scheduled())
        assert sum(result.count(tid) for result in results) == 1
        claims = await asyncio.gather(repo.claim_shard("scheduled-1"), other.claim_shard("scheduled-2"))
        assert len([claim for claim in claims if claim]) == 1
        current = await repo.get_task(tid)
        assert current["run_number"] == 2 and current["next_run_at"]
        for claim in claims:
            if claim:
                await repo.finish(claim["lease_token"], "completed")
        await repo.action(tid, "stop")
    finally:
        await repo.close()
        await other.close()


@pytest.mark.asyncio
@pytest.mark.skipif(
    os.getenv("MEDIACRAWLER_RUN_MYSQL_QA") != "1", reason="requires a disposable MySQL fixture"
)
async def test_independent_processes_admit_each_id_once():
    repo = TaskRepository()
    assert not repo.sqlite
    async with repo.write() as db:
        accounts = [repo.new_account("QA", "xhs", "qrcode") for _ in range(2)]
        db.add_all(accounts)
    t = await TaskService(repo).create(
        TaskCreateRequest(
            platform="xhs",
            targets=["a", "b"],
            account_ids=[a.account_id for a in accounts],
            content_limit=2,
            comment_limit=2,
        )
    )
    tid = t["task_id"]
    await repo.action(tid, "start")
    claims = await asyncio.gather(*(repo.claim_shard("QA-" + str(i)) for i in range(4)))
    claims = [c for c in claims if c]
    assert len(claims) == 2 and len({c["account_id"] for c in claims}) == 2
    script = """
import asyncio,sys
from database import task_mapping as ctx
async def main():
    stamp,unique=sys.argv[1:]
    await ctx.save('xhs',{'note_id':stamp})
    await ctx.save('xhs',{'comment_id':stamp,'note_id':stamp},True)
    await ctx.save('xhs',{'note_id':unique})
    await ctx.save('xhs',{'comment_id':unique,'note_id':stamp},True)
asyncio.run(main())
"""
    stamp = str(uuid4())
    try:
        procs = await asyncio.gather(
            *(
                asyncio.create_subprocess_exec(
                    sys.executable,
                    "-c",
                    script,
                    stamp,
                    str(uuid4()),
                    env={**os.environ, "MEDIACRAWLER_LEASE": c["lease_token"]},
                )
                for c in claims
            )
        )
        assert await asyncio.gather(*(p.wait() for p in procs)) == [0, 0]
        result = await repo.get_task(tid)
        assert result["content_count"] == result["comment_count"] == 2 and result["duplicate_count"] == 2
        assert sum(s["stored_content_count"] for s in result["shards"]) == 2
        assert sum(s["stored_comment_count"] for s in result["shards"]) == 2
    finally:
        for c in claims:
            await repo.finish(c["lease_token"], "completed")
        await repo.close()


@pytest.mark.asyncio
@pytest.mark.skipif(
    os.getenv("MEDIACRAWLER_RUN_MYSQL_QA") != "1", reason="requires a disposable MySQL fixture"
)
async def test_two_workers_share_one_account_sequentially():
    repo = TaskRepository()
    task = await TaskService(repo).create(
        TaskCreateRequest(platform="xhs", targets=["first", "second"])
    )
    await repo.action(task["task_id"], "start")
    first = await repo.claim_shard("same-account-1")
    try:
        assert first is not None
        assert await repo.claim_shard("same-account-2") is None
        await repo.finish(first["lease_token"], "completed")
        second = await repo.claim_shard("same-account-2")
        assert second["account_id"] == first["account_id"] == task["account_ids"][0]
        await repo.finish(second["lease_token"], "completed")
        assert (await repo.get_task(task["task_id"]))["status"] == "completed"
    finally:
        await repo.close()


@pytest.mark.asyncio
@pytest.mark.skipif(
    os.getenv("MEDIACRAWLER_RUN_MYSQL_QA") != "1", reason="requires a disposable MySQL fixture"
)
async def test_mysql_remove_quota_preserves_shards_and_admits_more(monkeypatch):
    from api.services import task_store
    from database import task_mapping as ctx
    from tests.test_task_unlimited import edit_request

    repo = TaskRepository()
    monkeypatch.setattr(task_store, "_repo", repo)
    task = await TaskService(repo).create(
        TaskCreateRequest(platform="xhs", targets=["first", "second"], content_limit=15)
    )
    tid, prefix = task["task_id"], str(uuid4())
    try:
        await repo.action(tid, "start")
        claim = await repo.claim_shard("quota-worker")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
        for i in range(15):
            assert await ctx.save("xhs", {"note_id": f"{prefix}-{i}"})
        await ctx.checkpoint("search", page=2, done=True)
        await ctx.checkpoint("target", done=True)
        await repo.finish(claim["lease_token"], "completed")
        assert await repo.claim_shard("quota-worker") is None
        before = await repo.get_task(tid)
        edited = await TaskService(repo).update(tid, edit_request(before, content_limit=None))
        assert edited["total_quota"] is None and edited["status"] == "paused"
        assert edited["stored_content_count"] == 15
        assert edited["unassigned_stored_content_count"] == 0
        assert await repo.claim_shard("quota-worker") is None
        await repo.action(tid, "resume")
        resumed = await repo.claim_shard("quota-worker")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", resumed["lease_token"])
        assert resumed["shard_id"] == claim["shard_id"]
        assert await ctx.progress("search") == {}
        assert (await ctx.progress("detail", f"{prefix}-0"))["done"]
        for i in range(20):
            assert await ctx.save("xhs", {"note_id": f"{prefix}-{i}"}) == (i >= 15)
        assert not await ctx.full("content")
        await repo.finish(resumed["lease_token"], "completed")
        second = await repo.claim_shard("quota-worker")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", second["lease_token"])
        assert await ctx.save("xhs", {"note_id": prefix + "-second"})
        await repo.finish(second["lease_token"], "completed")
        result = await repo.get_task(tid)
        assert result["content_count"] == result["stored_content_count"] == 21
        assert [s["stored_content_count"] for s in result["shards"]] == [20, 1]
    finally:
        await repo.close()


@pytest.mark.asyncio
@pytest.mark.skipif(
    os.getenv("MEDIACRAWLER_RUN_MYSQL_QA") != "1", reason="requires a disposable MySQL fixture"
)
@pytest.mark.parametrize("manual", [False, True])
async def test_mysql_concurrent_reauth_preserves_original_task(monkeypatch, manual):
    from api.services import task_store
    from api.services.browser_verification import verification_state
    from database import task_mapping as ctx

    repo = TaskRepository()
    monkeypatch.setattr(task_store, "_repo", repo)
    task = await TaskService(repo).create(TaskCreateRequest(platform="xhs", targets=["reauth"]))
    tid = task["task_id"]
    try:
        await repo.action(tid, "start")
        claim = await repo.claim_shard("reauth-worker")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
        assert await ctx.save("xhs", {"note_id": str(uuid4())})
        await ctx.checkpoint("search", page=16)
        await repo.finish(claim["lease_token"], "failed" if manual else "awaiting_login", "verification required")
        results = await asyncio.gather(*(
            repo.reauthenticate(tid, claim["shard_id"], manual=manual) for _ in range(3)
        ))
        assert all(r["task_id"] == tid for r in results)
        if manual:
            sessions = {r["shards"][0]["verification"]["session_id"] for r in results}
            assert len(sessions) == 1
            assert all(r["shards"][0]["verification"]["phase"] == "queued" for r in results)
            assert not any(r["shards"][0]["reauth_requested"] for r in results)
        else:
            assert all(r["shards"][0]["reauth_requested"] for r in results)
        resumed = await repo.claim_shard("reauth-worker")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", resumed["lease_token"])
        assert resumed["shard_id"] == claim["shard_id"] and resumed["current_page"] == 16
        await ctx.login_state(True)
        if manual:
            await verification_state("checking")
        assert not (await repo.get_task(tid))["shards"][0]["reauth_requested"]
        await repo.finish(resumed["lease_token"], "completed")
        assert (await repo.get_task(tid))["stored_content_count"] == 1
    finally:
        await repo.close()
