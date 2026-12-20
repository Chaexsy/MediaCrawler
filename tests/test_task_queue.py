"""Transactional queue and API regression tests; each case owns an empty SQLite database."""

import asyncio
import json
import os
import signal
import sys
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path

import httpx
import pytest
import pytest_asyncio
from cryptography.fernet import Fernet
from sqlalchemy.ext.asyncio import create_async_engine

from api.main import app
from api.routers import tasks as routes
from api.schemas.tasks import TaskCreateRequest, ProxyPoolCreateRequest
from api.services import proxy_service, task_results, task_store
from api.services.task_service import TaskService, find_qr, qr_path, end_group
from api.services.task_store import TaskRepository, utcnow
from config.capabilities import FIELDS
from database import task_mapping as ctx, task_models as m


@asynccontextmanager
async def isolated_queue(tmp_path, monkeypatch):
    url = "sqlite+aiosqlite:///" + (tmp_path / "queue.db").as_posix()
    monkeypatch.setenv("MEDIACRAWLER_TASK_DB_URL", url)
    monkeypatch.setenv("MEDIACRAWLER_TASK_DB_OPTION", "sqlite")
    monkeypatch.setenv("MEDIACRAWLER_TASK_QR_DIR", str(tmp_path / "qr"))
    monkeypatch.setenv("MEDIACRAWLER_ACCOUNT_PROFILE_ROOT", str(tmp_path / "accounts"))
    monkeypatch.setenv("MEDIACRAWLER_SESSION_KEY", Fernet.generate_key().decode())
    repo = TaskRepository(create_async_engine(url))
    monkeypatch.setattr(task_store, "_repo", repo)
    monkeypatch.setattr(routes, "repo", repo)
    monkeypatch.setattr(routes, "service", TaskService(repo))
    await repo.ensure_schema()
    try:
        yield repo
    finally:
        await repo.close()


@pytest_asyncio.fixture
async def repo(tmp_path, monkeypatch, authorized_test_accounts):
    async with isolated_queue(tmp_path, monkeypatch) as queue:
        yield queue


async def seed_account(repo, platform="xhs"):
    async with repo.write() as db:
        account = repo.new_account(await repo.account_alias(db, platform), platform, "qrcode")
        db.add(account)
        return account.account_id


async def draft(repo, **values):
    if "account_ids" not in values:
        values["account_ids"] = [await seed_account(repo, values.get("platform", "xhs"))]
    return await TaskService(repo).create(
        TaskCreateRequest(**{"name": "采集", "platform": "xhs", "targets": ["第一", "第二"], **values})
    )


@pytest.mark.asyncio
async def test_atomic_claim_fenced_replay_and_global_quota(repo, monkeypatch):
    async with repo.write() as db:
        accounts = [repo.new_account("Account " + str(i), "xhs", "qrcode") for i in range(3)]
        db.add_all(accounts)
    assert len({a.profile_path for a in accounts}) == 3
    t = await draft(repo, account_ids=[a.account_id for a in accounts], content_limit=2, comment_limit=2)
    tid = t["task_id"]
    assert await repo.claim_shard("early") is None
    with pytest.raises(ValueError):
        await repo.action(tid, "resume")
    await repo.action(tid, "start")
    claims = await asyncio.gather(repo.claim_shard("a"), repo.claim_shard("b"))
    (c,) = [row for row in claims if row]
    monkeypatch.setenv("MEDIACRAWLER_LEASE", c["lease_token"])
    assert await ctx.save("xhs", {"note_id": "one", "source_keyword": "第一"})
    assert await ctx.save("xhs", {"comment_id": "c1", "note_id": "one"}, True)
    await ctx.checkpoint("comments", "one", cursor="again")
    await ctx.checkpoint("search", page=2, search_id="search-1")
    assert (await repo.action(tid, "pause"))["status"] == "pausing"
    with pytest.raises(ctx.BoundaryExit):
        await ctx.checkpoint("search", page=3)
    await repo.finish(c["lease_token"], "interrupted")
    assert (await repo.get_task(tid))["status"] == "paused"
    await repo.action(tid, "resume")
    c2 = await repo.claim_shard("c")
    assert c2["account_id"] == accounts[0].account_id and c2["current_page"] == 2
    with pytest.raises(ctx.BoundaryExit):
        await ctx.save("xhs", {"note_id": "stale"})
    monkeypatch.setenv("MEDIACRAWLER_LEASE", c2["lease_token"])
    assert (await ctx.progress("comments", "one")) == {"cursor": "again"}
    assert not await ctx.save("xhs", {"comment_id": "c1", "note_id": "one"}, True)
    await repo.finish(c2["lease_token"], "completed")
    c3 = await repo.claim_shard("d")
    assert c3["account_id"] == accounts[1].account_id
    monkeypatch.setenv("MEDIACRAWLER_LEASE", c3["lease_token"])
    assert not await ctx.save("xhs", {"note_id": "one"})
    assert await ctx.save("xhs", {"note_id": "two"})
    assert not await ctx.save("xhs", {"note_id": "three"})
    assert await ctx.save("xhs", {"comment_id": "c2", "note_id": "two"}, True)
    assert not await ctx.save("xhs", {"comment_id": "c3", "note_id": "one"}, True)
    await repo.finish(c3["lease_token"], "completed")
    t = await repo.get_task(tid)
    assert (t["status"], t["content_count"], t["comment_count"], t["duplicate_count"]) == (
        "completed",
        2,
        2,
        2,
    )
    assert [(s["stored_content_count"], s["stored_comment_count"]) for s in t["shards"]] == [(1, 1), (1, 1)]
    assert (
        await task_results.results(
            repo,
            task_results.statement("xhs", "content", tid, account_id=accounts[1].account_id)[0],
            10,
            0,
        )
    )["total"] == 1
    await repo.action(tid, "reset")
    reset = await repo.get_task(tid)
    assert reset["content_count"] == 0
    assert all(s["stored_content_count"] == s["stored_comment_count"] == 0 for s in reset["shards"])
    assert (await task_results.results(repo, task_results.statement("xhs", "content")[0], 10, 0))[
        "total"
    ] == 2


@pytest.mark.asyncio
async def test_shard_first_hit_counts_and_same_account_reuse(repo, monkeypatch):
    task = await draft(repo, content_limit=5)
    tid = task["task_id"]
    await repo.action(tid, "start")
    first = await repo.claim_shard("w1")
    assert first["account_id"] == task["account_ids"][0]
    monkeypatch.setenv("MEDIACRAWLER_LEASE", first["lease_token"])
    assert await ctx.save("xhs", {"note_id": "shared"})
    assert await ctx.save("xhs", {"note_id": "shared", "comment_id": "shared-comment"}, True)
    await ctx.login_state(True)
    await repo.finish(first["lease_token"], "completed")
    second = await repo.claim_shard("w2")
    assert second["account_id"] == first["account_id"]
    async with repo.sessions() as db:
        assert (await db.get(m.CrawlerAccount, second["account_id"])).login_status == "verified"
    monkeypatch.setenv("MEDIACRAWLER_LEASE", second["lease_token"])
    assert not await ctx.save("xhs", {"note_id": "shared"})
    assert not await ctx.save("xhs", {"note_id": "shared", "comment_id": "shared-comment"}, True)
    assert await ctx.save("xhs", {"note_id": "new"})
    assert await ctx.save("xhs", {"note_id": "new", "comment_id": "new-comment"}, True)
    await repo.finish(second["lease_token"], "completed")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        for data in ((await client.get(f"/api/tasks/{tid}")).json(), (await client.get("/api/tasks")).json()["items"][0]):
            assert data["stored_content_count"] == data["stored_comment_count"] == 2
            assert data["unassigned_stored_content_count"] == data["unassigned_stored_comment_count"] == 0
            assert [(s["stored_content_count"], s["stored_comment_count"]) for s in data["shards"]] == [(1, 1), (1, 1)]
            assert all(s["skip_reason"] is None for s in data["shards"])


@pytest.mark.asyncio
async def test_quota_skips_unexecuted_shards_and_reads_legacy_status(repo, monkeypatch):
    task = await draft(repo, targets=["first", "second", "third"], content_limit=1)
    tid = task["task_id"]
    await repo.action(tid, "start")
    claim = await repo.claim_shard("w1")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    assert await ctx.save("xhs", {"note_id": "only"})
    await repo.finish(claim["lease_token"], "completed")
    assert await repo.claim_shard("w2") is None
    result = await repo.get_task(tid)
    assert result["status"] == "completed"
    assert [s["status"] for s in result["shards"]] == ["completed", "skipped", "skipped"]
    assert [s["stored_content_count"] for s in result["shards"]] == [1, 0, 0]
    assert all(s["skip_reason"] == "content_limit" and s["attempts"] == 0 for s in result["shards"][1:])
    assert sum("未执行" in log["message"] for log in await repo.logs(tid)) == 2
    async with repo.write() as db:
        for shard in (await repo.shards(db, tid))[1:]:
            shard.status = "completed"
    assert [s["status"] for s in (await repo.get_task(tid))["shards"]] == ["completed", "skipped", "skipped"]
    await repo.action(tid, "reset")
    reset = await repo.get_task(tid)
    assert all(s["status"] == "draft" and s["skip_reason"] is None for s in reset["shards"])


@pytest.mark.asyncio
@pytest.mark.parametrize("policy,expected", [("auto", "queued"), ("manual", "interrupted")])
async def test_heartbeat_recovery(repo, policy, expected):
    t = await draft(repo, recovery_policy=policy, targets=["a"])
    await repo.action(t["task_id"], "start")
    c = await repo.claim_shard("old")
    async with repo.write() as db:
        (await db.get(m.CrawlerTaskShard, c["shard_id"])).heartbeat_at = utcnow() - timedelta(minutes=1)
    assert await repo.reap_expired() == 1
    assert (await repo.get_task(t["task_id"]))["status"] == expected
    assert await repo.tick("old", "worker", c["lease_token"]) == "lost"
    if policy == "manual":
        await repo.action(t["task_id"], "resume")
    assert (await repo.claim_shard("new"))["lease_token"] != c["lease_token"]


@pytest.mark.asyncio
async def test_proxy_lease_circuit_qr_scope_and_redaction(repo):
    req = ProxyPoolCreateRequest(
        name="test",
        endpoints=[{"url": "http://user:private@host1:8111"}, {"url": "http://user:private@host2:8112"}],
    )
    pool = await proxy_service.save_pool(repo, req)
    pid = pool["pool_id"]
    t = await draft(repo, targets=["a"], proxy_pool_id=pid)
    tid = t["task_id"]
    await repo.action(tid, "start")
    c = await repo.claim_shard("w")
    token = c["lease_token"]
    first = await proxy_service.acquire(repo, token, pid)
    qr = qr_path(token)
    qr.parent.mkdir()
    qr.write_bytes(b"qr")
    assert await find_qr(repo, task_id=tid, account_id=c["account_id"]) == qr
    assert await find_qr(repo, task_id="another") is None
    async with repo.write() as db:
        s = await db.get(m.CrawlerTaskShard, c["shard_id"])
        lease = await db.get(m.CrawlerProxyLease, s.proxy_lease_id)
        endpoint = await db.get(m.CrawlerProxyEndpoint, lease.endpoint_id)
        assert "private" not in endpoint.url_encrypted and "user" not in endpoint.display_url
        lease.expires_at = utcnow() - timedelta(seconds=1)
    assert await repo.tick("w", "worker", token) == "proxy_expired"
    await repo.finish(token, "proxy_error")
    assert await find_qr(repo, task_id=tid) is None
    async with repo.write() as db:
        (await db.get(m.CrawlerTaskShard, c["shard_id"])).next_run_at = None
        assert (await db.get(m.CrawlerProxyEndpoint, endpoint.endpoint_id)).circuit_open_until > utcnow()
    c = await repo.claim_shard("w")
    assert await proxy_service.acquire(repo, c["lease_token"], pid) != first
    assert "private" not in json.dumps(await repo.logs(tid))


@pytest.mark.asyncio
async def test_existing_http_contract_and_capabilities(repo):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as client:
        for p, fields in FIELDS.items():
            cfg = {
                "name": p,
                "platform": p,
                "targets": ["搜索"],
                "filters": {k: next(reversed(v[1])) for k, v in fields.items()},
            }
            assert (await client.post("/api/tasks", json=cfg)).status_code == 201
            cfg["filters"]["region"] = "浦东"
            assert (await client.post("/api/tasks", json=cfg)).status_code == 422
        for mode in ["detail", "creator"]:
            assert (
                await client.post(
                    "/api/tasks",
                    json={
                        "platform": "xhs",
                        "crawler_type": mode,
                        "targets": ["id"],
                        "filters": {"sort": "general"},
                    },
                )
            ).status_code == 422
        req = {"platform": "xhs", "keywords": "demo", "save_option": "sqlite"}
        assert (await client.post("/api/crawler/start", json=req)).status_code == 400
        assert (await client.get("/api/accounts")).json() == []
        req["account_id"] = await seed_account(repo)
        assert (await client.post("/api/crawler/start", json=req)).status_code == 200
        assert (await client.get("/api/crawler/status")).json()["status"] == "running"
        assert (await client.post("/api/crawler/start", json=req)).status_code == 400
        assert (await client.get("/api/crawler/logs")).json()["logs"][0].keys() == {
            "id",
            "timestamp",
            "message",
            "level",
        }
        for _ in range(2):
            assert (await client.post("/api/crawler/stop")).status_code == 200
        assert (await client.get("/api/crawler/status")).json()["status"] == "idle"


@pytest.mark.asyncio
async def test_xhs_detail_refresh_preserves_known_metadata(repo, monkeypatch):
    from database.models import XhsNote, XhsNoteComment
    from sqlalchemy import select

    async with repo.write() as db:
        db.add(XhsNote(note_id="n1", nickname="旧*", source_keyword="摄影", location="西湖", app_location_label="杭州·西湖"))
        db.add(XhsNoteComment(note_id="n1", comment_id="c1", nickname="评*"))

    for metadata, commenter in [({"nickname": "完整作者", "location": "西湖"}, "完整评论者"),
                                ({"nickname": "", "location": ""}, "")]:
        task = await draft(repo, targets=["n1"], crawler_type="detail")
        await repo.action(task["task_id"], "start")
        claim = await repo.claim_shard("test-worker")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
        assert await ctx.save("xhs", {"note_id": "n1", "source_keyword": "", **metadata})
        assert await ctx.save("xhs", {"comment_id": "c1", "note_id": "n1", "nickname": commenter}, True)
        await repo.finish(claim["lease_token"], "completed")

    async with repo.sessions() as db:
        note = (await db.scalars(select(XhsNote))).one()
        assert (note.nickname, note.location, note.source_keyword) == ("完整作者", "西湖", "摄影")
        assert (await db.scalars(select(XhsNoteComment))).one().nickname == "完整评论者"
    query, fields = task_results.statement("xhs", "content", task["task_id"])
    payload = b"".join([chunk async for chunk in task_results.export(repo, query, fields, "json")])
    record = json.loads(payload)[0]
    assert (record["location"], record["app_location_label"]) == ("西湖", "杭州·西湖")

    task = await draft(repo, targets=["n1"], crawler_type="detail")
    await repo.action(task["task_id"], "start")
    claim = await repo.claim_shard("test-worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    assert await ctx.save("xhs", {"note_id": "n1", "location": "另一个地点"})
    async with repo.sessions() as db:
        note = (await db.scalars(select(XhsNote))).one()
        assert note.location == "另一个地点" and note.app_location_label is None


@pytest.mark.asyncio
async def test_scoped_file_export_rebuild(repo, tmp_path, monkeypatch):
    t = await draft(repo, targets=["a"], save_option="json")
    await repo.action(t["task_id"], "start")
    c = await repo.claim_shard("w")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", c["lease_token"])
    await ctx.save("xhs", {"note_id": "1", "title": "中文笔记", "xsec_token": "test-only"})
    async with repo.sessions() as db:
        task = await db.get(m.CrawlerTask, t["task_id"])
        shard = await db.get(m.CrawlerTaskShard, c["shard_id"])
    for _ in range(2):
        await task_results.materialize(repo, task, shard, tmp_path)
    data = json.loads((tmp_path / "xhs_content.json").read_text(encoding="utf8"))
    assert len(data) == 1 and data[0]["title"] == "中文笔记" and "xsec_token" not in data[0]


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups")
@pytest.mark.asyncio
async def test_supervisor_terminates_process_group(tmp_path):
    child = "import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(60)"
    script = 'import subprocess,sys,time,signal;signal.signal(signal.SIGTERM,signal.SIG_IGN);p=subprocess.Popen([sys.executable,"-c",sys.argv[1]]);print(p.pid,flush=True);time.sleep(60)'
    proc = await asyncio.create_subprocess_exec(
        sys.executable, "-c", script, child, start_new_session=True, stdout=asyncio.subprocess.PIPE
    )
    pid = int(await proc.stdout.readline())
    end_group(proc)
    await asyncio.sleep(0.15)
    end_group(proc, True)
    assert await asyncio.wait_for(proc.wait(), 5) == -signal.SIGKILL
    stat = Path(f"/proc/{pid}/stat")
    assert not stat.exists() or stat.read_text().split()[2] == "Z"


@pytest.mark.asyncio
async def test_profile_busy_uses_spare_but_access_restriction_requires_operator(repo):
    async with repo.write() as db:
        accounts = [repo.new_account("QA", "xhs", "qrcode") for _ in range(2)]
        db.add_all(accounts)
    t = await draft(repo, targets=["a"], account_ids=[a.account_id for a in accounts])
    await repo.action(t["task_id"], "start")
    first = await repo.claim_shard("a")
    await repo.finish(first["lease_token"], "account_unavailable", "profile busy")
    spare = await repo.claim_shard("b")
    assert spare["account_id"] == accounts[1].account_id
    await repo.finish(spare["lease_token"], "awaiting_login", "platform verification")
    assert (await repo.get_task(t["task_id"]))[
        "status"
    ] == "awaiting_login" and not await repo.claim_shard("a")


@pytest.mark.skipif(os.name != "posix", reason="Chromium POSIX singleton files")
def test_profile_guard_excludes_worker_and_cleans_stale_managed_lock(tmp_path):
    from api.services.task_profile import locked_profile, ProfileBusy

    directory = tmp_path / "account"
    directory.mkdir()
    (directory / ".mediacrawler.lock").write_text("old-worker")
    lock = directory / "SingletonLock"
    lock.symlink_to("old-worker-123")
    with locked_profile(directory):
        assert not lock.is_symlink()
        with pytest.raises(ProfileBusy):
            with locked_profile(directory):
                pass


@pytest.mark.asyncio
async def test_health_check_exercises_both_endpoints(repo, monkeypatch):
    from unittest.mock import AsyncMock, MagicMock
    from api.services import proxy_service

    pool = await proxy_service.save_pool(
        repo,
        ProxyPoolCreateRequest(
            name="static", endpoints=[{"url": "http://a:80"}, {"url": "http://b:80"}]
        ),
    )

    def client(proxy, **kwargs):
        session = MagicMock()
        session.get = AsyncMock(
            return_value=httpx.Response(200) if proxy.endswith("a:80") else httpx.Response(503)
        )
        session.__aenter__.return_value = session
        return session

    monkeypatch.setattr(proxy_service.httpx, "AsyncClient", client)
    result = await proxy_service.check_pool(repo, pool["pool_id"])
    assert result["tested"] == 2 and result["healthy"] == 1
    assert (await proxy_service.pools(repo, pool["pool_id"]))[0]["healthy_endpoint_count"] == 1


@pytest.mark.asyncio
async def test_legacy_note_update_keeps_matching_app_label(repo):
    from database.models import XhsNote
    from sqlalchemy import select
    from store.xhs._store_impl import XhsDbStoreImplement

    async with repo.write() as db:
        db.add(XhsNote(note_id="legacy-place", location="西海小学", app_location_label="佛山·西海小学"))
    for place, expected in [("西海小学", "佛山·西海小学"), ("", "佛山·西海小学"), ("新地点", None)]:
        async with repo.write() as db:
            await XhsDbStoreImplement().update_content(db, {"note_id": "legacy-place", "location": place})
        async with repo.sessions() as db:
            note = await db.scalar(select(XhsNote).where(XhsNote.note_id == "legacy-place"))
            assert note.app_location_label == expected
