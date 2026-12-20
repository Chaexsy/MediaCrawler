"""Regression coverage for query semantics, ownership deletion and artifact recovery."""

import asyncio
from datetime import datetime, timezone
from unittest.mock import patch

import httpx
import pytest
from sqlalchemy import select, func, delete
from uuid import uuid4

from api.main import app
from api.schemas.tasks import TaskCreateRequest
from api.services import task_deletion as deletion
from config.task_filters import published_date, rejection_reason
from database import task_mapping as ctx, task_models as m
from database.models import XhsNote, XhsNoteComment
from tests.test_task_queue import repo, draft, seed_account


def test_cleanup_root_matches_api_file_root():
    from api.routers.data import DATA_DIR

    assert deletion.DATA_ROOT == DATA_DIR / "tasks"


@pytest.mark.parametrize(
    "platform,item",
    [
        ("xhs", {"time": 1793462400000}),
        ("dy", {"create_time": 1793462400}),
        ("wb", {"create_time": 1793462400}),
        ("tieba", {"publish_time": "2026-11-01 00:00"}),
    ],
)
def test_dates(platform, item):
    assert published_date(platform, item) == "2026-11-01"
    assert (
        rejection_reason(platform, item, {"date_from": "2026-11-01", "date_to": "2026-11-01"}, [])
        is None
    )
    assert rejection_reason(platform, item, {"date_to": "2026-10-31"}, []) == "发布时间"


@pytest.mark.parametrize(
    "filters",
    [
        {"date_from": "2026-11-31"},
        {"date_from": "2026-11-02", "date_to": "2026-11-01"},
        {"city": " "},
        {"city": ["佛山"]},
        {"keyword_operator": "xor"},
        {"date_to": "2026-1-1"},
    ],
)
def test_invalid_filters(filters):
    with pytest.raises(ValueError):
        TaskCreateRequest(platform="xhs", targets=["a"], filters=filters)


def test_search_keywords_and_missing_location_or_time():
    filters = {"keyword_operator": "all", "city": "佛山", "date_from": "2026-11-01"}
    item = {"title": "佛山亲子活动", "time": 1793462400000}
    assert rejection_reason("xhs", item, filters, ["佛山", "亲子"]) is None
    assert rejection_reason("xhs", item, filters, ["佛山", "露营"]) is None
    assert rejection_reason("xhs", item, {"keyword_operator": "any"}, ["佛山", "露营"]) is None
    assert (
        rejection_reason(
            "xhs",
            {"source_keyword": "佛山", "ip_location": "佛山", "app_location_label": "佛山"},
            {"city": "佛山"},
            [],
        )
        == "城市或地点"
    )
    assert rejection_reason("xhs", {"location": "佛山·西海小学"}, {"city": "佛山"}, []) is None
    assert rejection_reason("xhs", {}, {"date_from": "2026-11-01"}, []) == "发布时间"
    assert (
        rejection_reason("xhs", {"title": "ＡＢＣ"}, {"keyword_operator": "all"}, ["abc"]) is None
    )
    # End date includes the final local second, excluding the following midnight.
    assert (
        published_date(
            "dy",
            {"create_time": datetime(2026, 11, 1, 15, 59, 59, tzinfo=timezone.utc).timestamp()},
        )
        == "2026-11-01"
    )
    assert (
        published_date(
            "dy", {"create_time": datetime(2026, 11, 1, 16, tzinfo=timezone.utc).timestamp()}
        )
        == "2026-11-02"
    )


@pytest.mark.asyncio
async def test_filter_admission_shards_and_quota(repo, monkeypatch):
    t = await draft(
        repo,
        targets=["佛山", "亲子"],
        filters={"keyword_operator": "all", "city": "佛山"},
        content_limit=1,
    )
    assert len(t["shards"]) == 1 and t["shards"][0]["target"] == "佛山 亲子"
    await repo.action(t["task_id"], "start")
    c = await repo.claim_shard("qa")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", c["lease_token"])
    assert not await ctx.save("xhs", {"note_id": "no", "title": "广州"})
    assert not await ctx.save("xhs", {"comment_id": "c", "note_id": "no"}, True)
    assert not await ctx.admitted("no")
    assert not await ctx.full("content")
    assert await ctx.save("xhs", {"note_id": "yes", "title": "佛山"})
    assert await ctx.full("content")
    await repo.finish(c["lease_token"], "completed")
    assert (await repo.get_task(t["task_id"]))["content_count"] == 1
    assert any("未通过城市或地点筛选" in row["message"] for row in await repo.logs(t["task_id"]))
    legacy = await draft(repo, targets=["a", "b"])
    assert len(legacy["shards"]) == 2


async def seed(repo, monkeypatch, name, ids):
    t = await draft(repo, name=name, targets=["qa"])
    await repo.action(t["task_id"], "start")
    c = await repo.claim_shard(name)
    monkeypatch.setenv("MEDIACRAWLER_LEASE", c["lease_token"])
    for identity in ids:
        await ctx.save("xhs", {"note_id": identity, "title": identity})
        await ctx.save("xhs", {"comment_id": identity + "-comment", "note_id": identity}, True)
    await repo.finish(c["lease_token"], "completed")
    return t["task_id"]


@pytest.mark.asyncio
async def test_clear_shared_results_and_reset(repo, monkeypatch, tmp_path):
    from api.routers import data as data_routes

    monkeypatch.setattr(data_routes, "DATA_DIR", tmp_path)
    monkeypatch.setattr(deletion, "DATA_ROOT", tmp_path / "tasks")
    first = await seed(repo, monkeypatch, "first", ["shared", "exclusive"])
    second = await seed(repo, monkeypatch, "second", ["shared"])
    async with repo.write() as db:
        db.add(XhsNote(note_id="legacy", title="history"))
    directory = deletion.DATA_ROOT / first
    directory.mkdir(parents=True)
    (directory / "notes.json").write_text("[]")
    result = await deletion.remove(repo, first)
    assert result["content_deleted"] == result["comments_deleted"] == 1
    assert result["content_unlinked"] == result["comments_unlinked"] == 2
    assert (await repo.get_task(first))["status"] == "draft"
    assert (await repo.get_task(first))["content_count"] == 0
    assert (await repo.get_task(second))["content_count"] == 1
    with pytest.raises(ValueError, match="附件"):
        await repo.action(first, "start")
    assert first in await deletion.hidden_task_files(repo)
    with patch.object(deletion.shutil, "rmtree", side_effect=OSError("busy")):
        await deletion.cleanup_artifacts(repo)
    assert first in await deletion.hidden_task_files(repo)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as client:
        assert (await client.get("/api/data/files")).json()["files"] == []
        assert (
            await client.get(f"/api/data/files/tasks/.cleanup/{first}/notes.json")
        ).status_code == 404
    await deletion.cleanup_artifacts(repo)
    assert not directory.exists()
    assert first not in await deletion.hidden_task_files(repo)
    async with repo.sessions() as db:
        assert set(await db.scalars(select(XhsNote.note_id))) == {"legacy", "shared"}
    await repo.action(first, "start")


@pytest.mark.asyncio
async def test_stale_cleanup_cannot_acknowledge_new_request(repo, monkeypatch, tmp_path):
    monkeypatch.setattr(deletion, "DATA_ROOT", tmp_path / "tasks")
    task = await draft(repo, targets=["qa"])
    tid = task["task_id"]
    directory = deletion.DATA_ROOT / tid
    directory.mkdir(parents=True)
    (directory / "old.json").write_text("[]")
    await deletion.remove(repo, tid)

    async def concurrent_cleanup(function, path):
        function(path)
        # Another scheduler acknowledges this request and a later deletion is queued.
        async with repo.write() as db:
            await db.execute(
                delete(m.CrawlerArtifactCleanup).where(m.CrawlerArtifactCleanup.task_id == tid)
            )
            db.add(m.CrawlerArtifactCleanup(task_id=tid, cleanup_id=str(uuid4())))
        directory.mkdir()
        (directory / "new.json").write_text("[]")

    with patch.object(deletion.asyncio, "to_thread", side_effect=concurrent_cleanup):
        await deletion.cleanup_artifacts(repo)
    assert tid in await deletion.hidden_task_files(repo)
    assert (directory / "new.json").exists()
    await deletion.cleanup_artifacts(repo)
    assert tid not in await deletion.hidden_task_files(repo)


@pytest.mark.asyncio
async def test_delete_task_is_idempotent_and_preserves_accounts(repo, monkeypatch):
    first = await seed(repo, monkeypatch, "first", ["keep"])
    second = await seed(repo, monkeypatch, "second", ["remove"])
    assert (await deletion.remove(repo, first, delete_task=True, delete_results=False))[
        "content_deleted"
    ] == 0
    await deletion.remove(repo, second, delete_task=True)
    assert await repo.get_task(first) is None
    assert await repo.get_task(second) is None
    assert (await deletion.remove(repo, second, delete_task=True))["deleted"]
    async with repo.sessions() as db:
        assert set(await db.scalars(select(XhsNote.note_id))) == {"keep"}
        assert await db.scalar(select(func.count()).select_from(m.CrawlerAccount)) == 2
        for model in (
            m.CrawlerTaskShard,
            m.CrawlerTaskContentMap,
            m.CrawlerTaskCommentMap,
            m.CrawlerTaskLog,
            m.CrawlerCheckpoint,
        ):
            assert await db.scalar(select(func.count()).select_from(model)) == 0


@pytest.mark.asyncio
async def test_legacy_comments_keep_parent(repo, monkeypatch):
    tid = await seed(repo, monkeypatch, "first", ["parent"])
    async with repo.write() as db:
        db.add(XhsNoteComment(note_id="parent", comment_id="legacy-comment"))
    result = await deletion.remove(repo, tid)
    assert result["content_deleted"] == 0 and result["comments_deleted"] == 1


@pytest.mark.asyncio
async def test_api_search_summary_delete_and_active_conflict(repo):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as client:
        t = (
            await client.post(
                "/api/tasks",
                json={
                    "account_ids": [await seed_account(repo)],
                    "name": "QA 搜索",
                    "platform": "xhs",
                    "targets": ["a"],
                    "filters": {"city": "佛山"},
                },
            )
        ).json()
        tid = t["task_id"]
        assert (await client.get("/api/tasks/summary")).json()["total"] == 1
        assert (await client.get("/api/tasks", params={"keyword": "QA"})).json()["total"] == 1
        assert (await client.get("/api/tasks", params={"keyword": "%"})).json()["total"] == 0
        await repo.action(tid, "start")
        assert (await client.delete(f"/api/tasks/{tid}/results")).status_code == 409
        assert (await client.delete(f"/api/tasks/{tid}")).status_code == 409
        claim = await repo.claim_shard("qa")
        await repo.action(tid, "stop")
        assert (await client.delete(f"/api/tasks/{tid}")).status_code == 409
        await repo.finish(claim["lease_token"], "stopped")
        responses = await asyncio.gather(*(client.delete(f"/api/tasks/{tid}") for _ in range(2)))
        assert [r.status_code for r in responses] == [200, 200]
        assert (await client.get(f"/api/tasks/{tid}")).status_code == 404
