"""Exercise account operations against the public API, real queue and isolated profile roots."""
import asyncio
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select

from api.main import app
from api.services import account_lifecycle as lifecycle
from api.services.task_service import qr_path
from api.services.task_store import TaskRepository
from database import task_mapping as ctx, task_models as m
from tests.test_source_budgets import queue
from tests.test_task_queue import draft
from tools.account_identity import confirm_login
from tools.request_guard import RequestGuard


def api():
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def login(client, repo, monkeypatch, account, name="微光"):
    url = f"/api/accounts/{account['account_id']}"
    job = (await client.post(url + "/login")).json()
    claim = await repo.claim_shard("test-login")
    assert claim["task_id"] == job["task_id"]
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    await ctx.login_state(False)
    page = AsyncMock()
    page.evaluate.return_value = name
    assert await confirm_login(account["platform"], object(), page)
    await repo.finish(claim["lease_token"], "completed")
    return url


@pytest.mark.asyncio
@pytest.mark.parametrize("platform,count", [("xhs", 8), ("dy", 7), ("wb", 7), ("tieba", 6)])
async def test_signup_and_real_login_time(queue, monkeypatch, platform, count):
    async with api() as client:
        account = (await client.post("/api/accounts", json={"platform": platform, "remark": "常用"})).json()
        assert len(account["operations"]) == count and not account["bound_tasks"]
        assert account["daily_budget"] is account["expires_at"] is account["last_login_at"] is None
        assert "encrypted_cookies" not in account and "cleanup_qr_json" not in account
        url = await login(client, queue, monkeypatch, account)
        first, = (await client.get("/api/accounts")).json()
        assert first["name"] == "微光（常用）" and first["last_login_at"] and not first["login_required"]
        assert not first["bound_tasks"] and first["login_status"] == "verified"
        assert (await client.post(url + "/health")).status_code == 200
        check = await queue.claim_shard("test-health")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", check["lease_token"])
        assert await ctx.login_state(True)
        await queue.finish(check["lease_token"], "completed")
        latest, = (await client.get("/api/accounts")).json()
        assert first["last_login_at"] == latest["last_login_at"] < latest["last_verified_at"]
        duplicate = (await client.post("/api/accounts", json={"platform": platform, "remark": "常用"})).json()
        await login(client, queue, monkeypatch, duplicate)
        assert {a["name"] for a in (await client.get("/api/accounts")).json()} == {"微光（常用）", "微光（常用） · 02"}


@pytest.mark.asyncio
async def test_personal_grants_gate_task_and_individual_requests(queue, monkeypatch):
    async with api() as client:
        account = (await client.post("/api/accounts", json={"platform": "xhs", "operations": ["search", "sub_comments"],
                                                            "daily_budget": 1})).json()
        assert set(account["operations"]) == {"detail", "comments", "sub_comments", "search"}
        url = await login(client, queue, monkeypatch, account, None)
        task = await draft(queue, account_ids=[account["account_id"]], enable_media=True)
        with pytest.raises(ValueError, match="媒体"):
            await queue.action(task["task_id"], "start")
        other = await draft(queue, account_ids=[account["account_id"]])
        await queue.action(other["task_id"], "start")
        lease = await queue.claim_shard("test")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", lease["lease_token"])
        guard = RequestGuard()
        with pytest.raises(ctx.BoundaryExit, match="authorization"):
            await guard.before_request("xhs", "metadata")
        await guard.before_request("xhs", "search")
        with pytest.raises(ctx.BoundaryExit, match="account_budget"):
            await guard.before_request("xhs", "search")
        await queue.finish(lease["lease_token"], "paused")
        assert (await client.patch(url, json={"daily_budget": None, "expires_at": "2020-01-01T00:00:00Z"})).is_success
        with pytest.raises(ValueError, match="有效期"):
            await queue.action(other["task_id"], "resume")
        assert (await client.patch(url, json={"expires_at": None})).is_success
        assert (await queue.action(other["task_id"], "resume"))["status"] == "queued"


@pytest.mark.asyncio
async def test_logout_waits_for_all_tasks_then_delete_restore_rebind_and_purge(queue, monkeypatch):
    async with api() as client:
        account = (await client.post("/api/accounts", json={"platform": "xhs"})).json()
        aid = account["account_id"]
        url = await login(client, queue, monkeypatch, account)
        assert (await client.delete(url)).status_code == 409
        profile = Path(account["profile_path"])
        profile.mkdir(parents=True)
        (profile / "test").write_text("test")
        tasks = [await draft(queue, name=str(i), account_ids=[aid], schedule_interval_minutes=10) for i in range(3)]
        async with queue.write() as db:
            (await db.get(m.CrawlerTask, tasks[2]["task_id"])).status = "archived"
        for task in tasks[:2]:
            await queue.action(task["task_id"], "start")
        current, = (await client.get("/api/accounts")).json()
        assert [t["name"] for t in current["bound_tasks"]] == ["0", "1"]
        lease = await queue.claim_shard("working")
        tid = lease["task_id"]
        monkeypatch.setenv("MEDIACRAWLER_LEASE", lease["lease_token"])
        assert await ctx.save("xhs", {"note_id": "saved"})
        qr = qr_path(lease["lease_token"])
        qr.parent.mkdir(exist_ok=True)
        qr.write_bytes(b"test")
        replies = await asyncio.gather(*(client.post(url + "/logout") for _ in range(2)))
        assert all(r.status_code == 202 for r in replies)
        assert not await lifecycle.process_cleanup(queue) and profile.is_dir()
        assert (await client.post(url + "/login")).status_code == 409
        assert (await queue.get_task(tid))["status"] == "pausing"
        await queue.finish(lease["lease_token"], "interrupted")
        second = TaskRepository()
        try:
            assert sum(await asyncio.gather(lifecycle.process_cleanup(second), lifecycle.process_cleanup(queue))) == 1
        finally:
            await second.close()
        assert not profile.exists() and not qr.exists()
        for task in tasks[:2]:
            paused = await queue.get_task(task["task_id"])
            assert paused["status"] == "paused" and paused["account_ids"] == [aid] and not paused["next_run_at"]
            assert "扫码登录" in paused["source_block"]
        assert (await client.delete(url)).status_code == 202
        assert await lifecycle.process_cleanup(queue)
        assert (await client.get("/api/accounts")).json() == []
        deleted, = (await client.get("/api/accounts?status=deleted")).json()
        assert deleted["deleted_at"] and deleted["operations"] == account["operations"]
        assert (await client.post(url + "/login")).status_code == 404
        assert (await client.post(url + "/restore")).is_success
        restored, = (await client.get("/api/accounts")).json()
        assert restored["login_required"] and not restored["bound_tasks"] and not restored["last_login_at"]
        assert (await client.delete(url)).is_success and await lifecycle.process_cleanup(queue)
        assert (await client.delete(url + "/purge")).json() == {"purged": 1}
        assert (await client.delete("/api/accounts/trash")).json() == {"purged": 0}
        task = await queue.get_task(tid)
        assert not task["account_ids"] and "待选账号" in task["source_block"]
        assert (await client.post(f"/api/tasks/{tid}/resume")).status_code == 409
        new = (await client.post("/api/accounts", json={"platform": "xhs"})).json()
        await login(client, queue, monkeypatch, new, "新账号")
        result = await client.post(f"/api/tasks/{tid}/switch-account", json=dict(mode="assign", account_id=new["account_id"],
            expected_account_name="新账号", request_id=str(uuid4()), expected_checkpoint_version=task["checkpoint_version"],
            expected_fingerprint=task["config_fingerprint"]))
        assert result.status_code == 200 and result.json()["status"] == "paused" and not result.json()["source_block"]
        await queue.action(tid, "resume")
        resumed = await queue.claim_shard("after")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", resumed["lease_token"])
        assert (await ctx.progress("detail", "saved"))["done"]
        assert not await ctx.save("xhs", {"note_id": "saved"})
        async with queue.sessions() as db:
            assert await db.scalar(select(m.CrawlerTaskContentMap.account_id)) == aid


@pytest.mark.asyncio
async def test_cleanup_retry_only_removes_the_original_generation(queue, monkeypatch):
    async with api() as client:
        account = (await client.post("/api/accounts", json={"platform": "dy"})).json()
        url = "/api/accounts/" + account["account_id"]
        profile = Path(account["profile_path"])
        profile.mkdir(parents=True)
        assert (await client.delete(url)).is_success
        def failed(*args):
            raise OSError("offline test")
        with monkeypatch.context() as patch:
            patch.setattr(lifecycle, "remove_local_files", failed)
            assert await lifecycle.process_cleanup(queue)
        row, = (await client.get("/api/accounts")).json()
        assert row["cleanup_error"] and not profile.exists()
        assert (await client.post(url + "/login")).status_code == 409
        assert (await client.delete(url)).is_success and await lifecycle.process_cleanup(queue)
        assert not list(profile.parent.iterdir())
        assert (await client.delete("/api/accounts/trash")).json() == {"purged": 1}


@pytest.mark.asyncio
async def test_shared_policy_and_pending_review_survive_configuration_purge(queue, monkeypatch):
    from api.services import account_risk, collection_diagnostics, source_control
    from tests.test_source_budgets import permission

    async with api() as client:
        account = (await client.post("/api/accounts", json={"platform": "xhs", "remark": "旧备注"})).json()
        url = await login(client, queue, monkeypatch, account)
        aid = account["account_id"]
        await source_control.save_source(queue, permission([aid], operations=["detail", "search", "login"]))
        assert (await client.get("/api/accounts")).json()[0]["operations"] == ["search", "detail"]
        task = await draft(queue, account_ids=[aid], enable_comments=False)
        event_id = await account_risk.record(queue, aid, "restricted", "待核对")
        assert (await client.post(url + "/logout")).is_success and await lifecycle.process_cleanup(queue)
        assert (await client.delete(url)).is_success and await lifecycle.process_cleanup(queue)
        assert (await client.delete("/api/accounts/trash")).json() == {"purged": 1}
        assert (await client.get("/api/accounts?status=deleted")).json() == []
        assert (await client.post(url + "/restore")).status_code == 404
        assert (await queue.get_task(task["task_id"]))["risk_blocked"]
        alerts = (await collection_diagnostics.overview(queue))["alerts"]
        assert any(a.get("deleted") and "旧备注" not in a["message"] for a in alerts)
        await account_risk.resolve(queue, aid, "已确认", event_id=event_id)
        assert not (await queue.get_task(task["task_id"]))["risk_blocked"]
