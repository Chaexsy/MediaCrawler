"""Independent account aliases, account-only sessions and offline task assignment."""
import asyncio
from uuid import uuid4

from alembic import command
import httpx
import pytest
import sqlalchemy as sa

from api.main import app
from api.services.task_service import TaskService
from database.migrate import configuration, upgrade
from database.task_models import CrawlerAccount
from tests.test_source_budgets import queue
from tests.test_task_queue import draft, repo
from tests.test_task_unlimited import edit_request


def test_account_migration_reserves_custom_names_and_preserves_profiles():
    engine = sa.create_engine("sqlite://")
    with engine.begin() as db:
        command.upgrade(configuration(db), "20261218_exact_content_01")
        table = sa.Table("crawler_accounts", sa.MetaData(), autoload_with=db)
        names = ["旧版控制台", "已归档 · 登录账号", "自定义", "小红书账号 01", "自定义"]
        from datetime import datetime
        now = datetime(2026, 12, 1)
        db.execute(table.insert(), [dict(account_id=str(i), name=name, platform="xhs", login_type="qrcode",
            profile_path=f"account/{i}", created_at=now, updated_at=now, login_status="verified",
            failure_count=0, needs_attention=False) for i, name in enumerate(names)])
        upgrade(db)
        upgrade(db)
        rows = db.execute(sa.select(CrawlerAccount.name, CrawlerAccount.legacy_default, CrawlerAccount.profile_path,
                                   CrawlerAccount.login_status).order_by(CrawlerAccount.account_id)).all()
        assert [r.name for r in rows] == ["小红书账号 02", "小红书账号 03", "自定义", "小红书账号 01", "小红书账号 04"]
        assert [r.legacy_default for r in rows] == [True, False, False, False, False]
        assert all(r.profile_path == f"account/{i}" and r.login_status == "verified" for i, r in enumerate(rows))


@pytest.mark.asyncio
async def test_aliases_are_independent_and_unique_under_concurrent_writes(repo):
    task = await draft(repo, name="旧任务")
    aid, = task["account_ids"]
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        first, = (await client.get("/api/accounts")).json()
        assert first["name"] == "小红书账号 01"
        created = await asyncio.gather(*(client.post("/api/accounts", json={"platform": "xhs", "name": name})
                                         for name in ("Bird", "  bird  ")))
        assert sorted(r.status_code for r in created) == [201, 409]
        assert (await client.post("/api/accounts", json={"platform": "dy", "name": "Bird"})).status_code == 201
        assert (await client.patch(f"/api/accounts/{aid}", json={"name": "BIRD"})).status_code == 409
        renamed = (await client.patch(f"/api/accounts/{aid}", json={"name": "  个人账号  "})).json()
        assert renamed["name"] == "个人账号" and renamed["profile_path"] == first["profile_path"]
        edited = await TaskService(repo).update(task["task_id"], edit_request(task, name="新任务", account_ids=[]))
        assert edited["account_ids"] == [aid]
        assert {a["name"].casefold() for a in (await client.get("/api/accounts?platform=xhs")).json()} == {"个人账号", "bird"}


@pytest.mark.asyncio
async def test_account_sessions_excluded_before_task_pagination_and_summary(repo):
    task = await draft(repo)
    aid, = task["account_ids"]
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        job = (await client.post(f"/api/accounts/{aid}/health")).json()
        assert (await client.post(f"/api/accounts/{aid}/login")).status_code == 409
        assert (await client.get("/api/accounts")).json()[0]["active_session_id"] == job["task_id"]
        page = (await client.get("/api/tasks?purpose=crawl&limit=1")).json()
        assert page["total"] == 1 and page["items"][0]["task_id"] == task["task_id"]
        assert (await client.get("/api/tasks/summary?purpose=crawl")).json() == {
            "total": 1, "running": 0, "completed": 0, "attention": 0}
        assert (await client.get("/api/tasks/summary")).json()["total"] == 2
        claim = await repo.claim_shard("account-check")
        await repo.finish(claim["lease_token"], "awaiting_login", "扫码超时")
        assert (await client.get("/api/accounts")).json()[0]["active_session_id"] is None
        assert (await client.get("/api/tasks/summary?purpose=crawl")).json()["attention"] == 0
        alerts = (await client.get("/api/diagnostics")).json()["alerts"]
        assert all(a.get("task_id") != job["task_id"] for a in alerts)


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["xhs", "dy", "wb"])
async def test_assign_by_name_while_paused_does_not_log_in_or_grant_access(queue, platform):
    task = await draft(queue, platform=platform)
    tid = task["task_id"]
    paused = await queue.action(tid, "pause")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        new = (await client.post("/api/accounts", json={"platform": platform, "name": "备用"})).json()
        aid = new["account_id"]
        payload = dict(mode="assign", account_id=aid, expected_account_name="备用", request_id=str(uuid4()),
                       expected_fingerprint=paused["config_fingerprint"], expected_checkpoint_version=paused["checkpoint_version"])
        url = f"/api/tasks/{tid}/switch-account"
        assert (await client.post(url + "/login", json=payload)).status_code == 422
        assert (await client.patch(f"/api/accounts/{aid}", json={"name": "新名称"})).status_code == 200
        assert (await client.post(url, json=payload)).status_code == 409
        assert (await queue.get_task(tid))["account_ids"] == task["account_ids"]
        payload["expected_account_name"] = "新名称"
        result = (await client.post(url, json=payload)).json()
        assert (await client.post(url, json=payload)).json() == result
        assert result["account_ids"] == [aid] and result["status"] == "paused" and result["source_block"]
        assert all(s["account_id"] == aid and not s["worker_id"] for s in result["shards"])
        assert (await client.get("/api/tasks")).json()["total"] == 1
        assert (await client.post(f"/api/tasks/{tid}/resume")).status_code == 409
        assert await queue.claim_shard("idle") is None
        login = await client.post(f"/api/accounts/{aid}/login")
        assert login.status_code == 200
        claim = await queue.claim_shard("login")
        assert claim["task_id"] == login.json()["task_id"] and claim["account_id"] == aid
        await queue.finish(claim["lease_token"], "stopped")
