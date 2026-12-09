"""Deletion and image preview through public API entry points."""

import asyncio
import json

import httpx
import pytest
from sqlalchemy import select

from api.main import app
from database import task_models as m
from database.models import XhsNote, XhsNoteComment
from api.services.result_images import image_urls
from tests.test_task_queue import repo
from tests.test_task_admin import seed


async def request_ids(repo, *ids):
    async with repo.sessions() as db:
        return list(await db.scalars(select(XhsNote.id).where(XhsNote.note_id.in_(ids))))


@pytest.mark.asyncio
async def test_shared_deletion_counts_children_and_legacy(repo, monkeypatch):
    first = await seed(repo, monkeypatch, "first", ["shared", "keep"])
    second = await seed(repo, monkeypatch, "second", ["shared"])
    async with repo.write() as db:
        db.add(
            XhsNoteComment(
                note_id="shared", comment_id="legacy-child", parent_comment_id="shared-comment"
            )
        )
        db.add(XhsNote(note_id="legacy"))
    ids = await request_ids(repo, "shared", "legacy")
    body = dict(platform="xhs", kind="content", record_ids=ids)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        impact = (await c.post("/api/data/records/delete-preview", json=body)).json()
        assert impact["content_count"] == impact["comment_count"] == 2
        assert {t["task_id"] for t in impact["tasks"]} == {first, second}
        assert (
            await c.request(
                "DELETE",
                "/api/data/records",
                json={**body, "confirmation": impact["confirmation"]},
            )
        ).status_code == 200
        for tid, expected in ((first, 1), (second, 0)):
            task = (await c.get("/api/tasks/" + tid)).json()
            assert task["stored_content_count"] == task["stored_comment_count"] == expected
            assert task["content_count"] == task["comment_count"] == expected + 1
            assert sum(s["stored_content_count"] for s in task["shards"]) == expected
            assert sum(s["stored_comment_count"] for s in task["shards"]) == expected
            assert (await c.get(f"/api/tasks/{tid}/results")).json()["total"] == expected
        tasks = (await c.get("/api/tasks")).json()["items"]
        assert sum(t["stored_content_count"] for t in tasks) == 1
        assert (await c.get("/api/data/records")).json()["total"] == 1
        assert (await c.get("/api/data/records?kind=comments")).json()["total"] == 1
        assert (await c.post("/api/data/records/delete-preview", json=body)).status_code == 409


@pytest.mark.asyncio
async def test_delete_revalidates_activity_and_confirmation_atomically(repo, monkeypatch):
    tid = await seed(repo, monkeypatch, "first", ["a", "b"])
    ids = await request_ids(repo, "a", "b")
    body = dict(platform="xhs", kind="content", record_ids=ids, task_id=tid)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        impact = (await c.post("/api/data/records/delete-preview", json=body)).json()
        async with repo.write() as db:
            db.add(XhsNoteComment(note_id="a", comment_id="new"))
        response = await c.request(
            "DELETE", "/api/data/records", json={**body, "confirmation": impact["confirmation"]}
        )
        assert response.status_code == 409
        assert (await c.get("/api/data/records")).json()["total"] == 2
        impact = (await c.post("/api/data/records/delete-preview", json=body)).json()
        async with repo.write() as db:
            (await db.get(m.CrawlerTask, tid)).status = "queued"
        assert (
            await c.request(
                "DELETE",
                "/api/data/records",
                json={**body, "confirmation": impact["confirmation"]},
            )
        ).status_code == 409
        async with repo.write() as db:
            (await db.get(m.CrawlerTask, tid)).status = "completed"
        responses = await asyncio.gather(
            *(
                c.request(
                    "DELETE",
                    "/api/data/records",
                    json={**body, "confirmation": impact["confirmation"]},
                )
                for _ in range(2)
            )
        )
        assert sorted(r.status_code for r in responses) == [200, 409]


@pytest.mark.asyncio
async def test_comment_subtree_and_invalid_selection(repo, monkeypatch):
    tid = await seed(repo, monkeypatch, "first", ["keep"])
    async with repo.write() as db:
        db.add(
            XhsNoteComment(note_id="keep", comment_id="child", parent_comment_id="keep-comment")
        )
        db.add(
            XhsNoteComment(note_id="keep", comment_id="grandchild", parent_comment_id="child")
        )
        identity = await db.scalar(
            select(XhsNoteComment.id).where(XhsNoteComment.comment_id == "keep-comment")
        )
    body = dict(platform="xhs", kind="comments", record_ids=[identity], task_id=tid)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        for invalid in ([], [0], list(range(1, 502))):
            assert (
                await c.post(
                    "/api/data/records/delete-preview", json={**body, "record_ids": invalid}
                )
            ).status_code == 422
        assert (
            await c.post("/api/data/records/delete-preview", json={**body, "task_id": "wrong"})
        ).status_code == 409
        impact = (await c.post("/api/data/records/delete-preview", json=body)).json()
        assert impact["comment_count"] == 3 and impact["content_count"] == 0
        assert (
            await c.request(
                "DELETE",
                "/api/data/records",
                json={**body, "confirmation": impact["confirmation"]},
            )
        ).status_code == 200
        task = (await c.get("/api/tasks/" + tid)).json()
        assert task["stored_content_count"] == 1 and task["stored_comment_count"] == 0


@pytest.mark.parametrize(
    "value",
    [
        "https://cdn.example/one,https://cdn.example/two",
        json.dumps("https://cdn.example/one,https://cdn.example/two"),
        '[{"url_default":"https://cdn.example/one"},{"url":"https://cdn.example/two"}]',
        ["https://cdn.example/one", "https://cdn.example/two"],
    ],
)
def test_image_formats(value):
    assert image_urls(value) == ["https://cdn.example/one", "https://cdn.example/two"]


@pytest.mark.asyncio
async def test_image_local_copy_precedence_and_path_safety(repo, monkeypatch, tmp_path):
    from api.routers import data

    monkeypatch.setattr(data, "DATA_DIR", tmp_path / "data")
    directory = data.DATA_DIR / "xhs/media/note"
    directory.mkdir(parents=True)
    (directory / "001.webp").write_bytes(b"saved-image")
    (directory / "video.mp4").write_bytes(b"video")
    async with repo.write() as db:
        row = XhsNote(
            note_id="note", image_list="http://cdn.example/first,https://cdn.example/second"
        )
        db.add(row)
        await db.flush()
        identity = row.id
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        images = (await c.get(f"/api/data/records/xhs/{identity}/images")).json()["images"]
        assert (
            images[0]["source"] == "local" and images[1]["url"] == "https://cdn.example/second"
        )
        response = await c.get(images[0]["url"])
        assert (
            response.content == b"saved-image"
            and response.headers["content-type"] == "image/webp"
        )
        assert (await c.get("/api/data/images/xhs/media/note/video.mp4")).status_code == 404
        (tmp_path / "private.png").write_bytes(b"private")
        assert (await c.get("/api/data/images/%2e%2e/private.png")).status_code == 404
        assert (await c.get("/api/data/records/xhs/999/images")).status_code == 404


@pytest.mark.parametrize("platform", ["xhs", "dy", "tieba", "wb"])
@pytest.mark.asyncio
async def test_delete_legacy_records_on_each_platform(repo, platform):
    from database.task_mapping import TABLES

    content, comments, key = TABLES[platform]
    async with repo.write() as db:
        row = content(**{key: "legacy-content"})
        db.add(row)
        db.add(comments(**{key: "legacy-content", "comment_id": "legacy-comment"}))
        await db.flush()
        identity = row.id
    body = dict(platform=platform, kind="content", record_ids=[identity])
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        impact = (await client.post("/api/data/records/delete-preview", json=body)).json()
        assert impact["content_count"] == impact["comment_count"] == 1
        assert not impact["tasks"]
        assert (await client.request("DELETE", "/api/data/records", json={**body, "confirmation": impact["confirmation"]})).status_code == 200
        assert (await client.get(f"/api/data/records?platform={platform}")).json()["total"] == 0
        assert (await client.get(f"/api/data/records?platform={platform}&kind=comments")).json()["total"] == 0
