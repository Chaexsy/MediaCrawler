"""Exact text groups are reversible and scoped to the filtered result set."""

import csv
import io

from alembic import command
import httpx
import pytest
import sqlalchemy as sa

from api.main import app
from database import task_mapping as ctx
from database.exact_content import text_digest
from database.migrate import configuration, upgrade, up_to_date
from database.models import XhsNote
from tests.test_lead_lifecycle import another
from tests.test_source_budgets import queue, start


def test_text_identity_preserves_boundaries_and_meaningful_characters():
    assert text_digest("标题 ", " A\r\nB ") == text_digest("标题", "A\nB")
    assert text_digest("标题", " \n ") is None
    assert text_digest("标题", None) is None
    assert text_digest("甲", "乙丙") != text_digest("甲乙", "丙")
    variants = ["A 01", "A  01", "a 01", "A 02", "A 01！", "A 01!", "A 01🐦"]
    assert len({text_digest("", value) for value in variants}) == len(variants)


def test_upgrade_indexes_old_rows_across_batches_without_changing_ids():
    engine = sa.create_engine("sqlite://")
    with engine.begin() as db:
        db.execute(sa.text("CREATE TABLE xhs_note (id INTEGER PRIMARY KEY, note_id TEXT, title TEXT, `desc` TEXT)"))
        db.execute(sa.text("INSERT INTO xhs_note VALUES (:id, :note, '寻主', :body)"), [
            dict(id=n, note=str(n), body="" if n == 5 else "玄凤") for n in range(1, 504)])
        db.execute(sa.text("CREATE TABLE weibo_note (id INTEGER PRIMARY KEY, content TEXT, observed_us INTEGER, reusable_detail BOOLEAN)"))
        db.execute(sa.text("INSERT INTO weibo_note VALUES (1, '全文', NULL, 0), (2, '摘要', 10, 0)"))
        command.stamp(configuration(db), "20261214_task_runs_media_01")
        upgrade(db)
        upgrade(db)
        assert up_to_date(db)
        assert db.execute(sa.text("SELECT COUNT(DISTINCT note_id), COUNT(text_sha256), MAX(text_sha256) FROM xhs_note")).one() == (
            503, 502, text_digest("寻主", "玄凤"))
        assert db.execute(sa.text("SELECT text_sha256 FROM weibo_note ORDER BY id")).scalars().all() == [
            text_digest(None, "全文"), None]
        assert sa.inspect(db).has_table("crawler_media_objects")


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["xhs", "dy", "wb", "tieba"])
async def test_group_before_paging_preserves_ids_and_comments(queue, platform):
    model, comment, field = ctx.TABLES[platform]
    async with queue.write() as db:
        for i, body in enumerate(["拾到玄凤", "拾到玄凤", "拾到玄凤！", "", None], start=1):
            data = {"content": body} if platform == "wb" else {"title": "寻主", "desc": body}
            db.add(model(**{field: str(i)}, **data))
            db.add(comment(**{field: str(i)}, comment_id=str(i), content="同样的评论"))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        url = "/api/data/records"
        params = dict(platform=platform, deduplicate=True, limit=2)
        first = (await client.get(url, params=params)).json()
        second = (await client.get(url, params={**params, "offset": 2})).json()
        assert (first["total"], first["original_total"]) == (4, 5)
        items = first["items"] + second["items"]
        assert [row[field] for row in items] == ["5", "4", "3", "1"]
        assert [row["identical_count"] for row in items] == [1, 1, 1, 2]
        assert all("text_sha256" not in row for row in items)
        assert (await client.get(url, params={**params, "format": "json"})).json() == items
        assert (await client.get(url, params={**params, "kind": "comments"})).json()["total"] == 5
        assert (await client.get(url, params={"platform": platform})).json()["total"] == 5


@pytest.mark.asyncio
async def test_task_filters_reselect_representative_and_edits_split_group(queue, monkeypatch):
    tid, lease = await start(queue, monkeypatch, targets=["寻主"])
    for note_id, place in [("one", "北京市"), ("two", "上海市")]:
        assert await ctx.save("xhs", dict(note_id=note_id, title="寻主", desc="拾到玄凤", location=place))
    await queue.finish(lease["lease_token"], "completed")
    aid = lease["account_id"]
    other, _ = await another(queue, monkeypatch, aid)
    assert await ctx.save("xhs", {"note_id": "two", "desc": "拾到玄凤"})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        url = f"/api/tasks/{tid}/results?deduplicate=true"
        posts = (await client.get(url)).json()
        assert posts["total"] == 1 and posts["original_total"] == 2
        assert posts["items"][0]["note_id"] == "one"
        assert (await client.get(url + "&province=上海市")).json()["items"][0]["note_id"] == "two"
        second = (await client.get(f"/api/tasks/{other}/results?deduplicate=true&keyword=收留")).json()
        assert second["items"][0]["note_id"] == "two" and second["original_total"] == 1
        account = (await client.get(f"/api/data/records?account_id={aid}&deduplicate=true")).json()
        assert account["items"][0]["identical_count"] == 2
        export = (await client.get(f"/api/tasks/{tid}/export?deduplicate=true&format=csv")).text
        row, = csv.DictReader(io.StringIO(export.lstrip("\ufeff")))
        assert row["note_id"] == "one" and row["identical_count"] == "2" and "text_sha256" not in row
        async with queue.write() as db:
            first = await db.get(XhsNote, 1)
            first.lead_status, first.withdrawn = "withdrawn", True
        assert (await client.get(url)).json()["items"][0]["note_id"] == "two"
        assert not await ctx.save("xhs", {"note_id": "two", "desc": "拾到虎皮"})
        assert (await client.get(url)).json()["total"] == 2
        assert (await queue.get_task(tid))["stored_content_count"] == 2
        assert not await ctx.save("xhs", {"note_id": "two", "desc": "拾到玄凤"})
        assert (await client.get(url)).json()["total"] == 1
        async with queue.write() as db:
            await db.delete(await db.get(XhsNote, 2))
        assert (await client.get(url)).json()["items"][0]["note_id"] == "one"


@pytest.mark.asyncio
async def test_summary_only_groups_after_full_text_confirmation(queue, monkeypatch):
    tid, _ = await start(queue, monkeypatch, platform="wb", targets=["鸟"])
    for identity in ("a", "b"):
        assert await ctx.save("wb", {"note_id": identity, "content": "摘要", "_complete": False})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        url = f"/api/tasks/{tid}/results?deduplicate=true"
        assert (await client.get(url)).json()["total"] == 2
        for identity in ("a", "b"):
            assert not await ctx.save("wb", {"note_id": identity, "content": "摘要", "_complete": True})
        assert (await client.get(url)).json()["total"] == 1
