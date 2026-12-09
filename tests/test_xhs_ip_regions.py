"""Public IP-region metadata through normal storage, queries, exports and upgrades."""
import httpx
import pytest
from alembic import command
from sqlalchemy import create_engine, inspect, select, text

import config
import store.xhs as store
import store.xhs._store_impl as implementation
from api.main import app
from config.regions import note_region
from database import task_mapping as ctx
from database.migrate import configuration, upgrade
from database.models import XhsNote, XhsNoteComment
from tests.test_task_queue import repo, draft


@pytest.mark.parametrize("label,province", [
    ("辽宁", "辽宁省"), ("香港", "香港特别行政区"),
    ("澳门", "澳门特别行政区"), ("中国台湾", "台湾省"),
])
def test_public_province_names(label, province):
    fields = note_region({"ip_location": label})
    assert fields["province"] == province
    assert fields["city"] is None
    assert fields["region_source"] == "ip_location"


def test_current_camel_case_ip_overrides_previous_snake_case_ip():
    assert note_region({"ipLocation": "吉林"}, {"ip_location": "辽宁"})["province"] == "吉林省"


@pytest.mark.asyncio
@pytest.mark.parametrize("managed", [False, True])
async def test_note_and_comment_ip_regions_in_storage_api_and_export(repo, monkeypatch, managed):
    monkeypatch.setattr(config, "SAVE_DATA_OPTION", "sqlite")
    monkeypatch.setattr(implementation, "get_session", repo.sessions.begin)
    task = await draft(repo, targets=["玄凤"])
    if managed:
        await repo.action(task["task_id"], "start")
        claim = await repo.claim_shard("qa")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    else:
        monkeypatch.delenv("MEDIACRAWLER_LEASE", raising=False)
    await store.update_xhs_note({"note_id": "one", "title": "养玄凤的崩溃瞬间…", "ip_location": "辽宁"})
    await store.update_xhs_note_comment("one", {"id": "reply", "content": "驱虫", "ipLocation": "浙江"})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        for kind, province, label in (("content", "辽宁省", "辽宁"), ("comments", "浙江省", "浙江")):
            params = {"platform": "xhs", "kind": kind, "province": province}
            response = await client.get("/api/data/records", params=params)
            assert response.status_code == 200
            row, = response.json()["items"]
            assert row["ip_location"] == label and row["city"] is None
            assert row["region_source"] == "ip_location"
            exported = await client.get("/api/data/records", params={**params, "format": "csv"})
            assert "ip_location" in exported.text and label in exported.text
            if managed:
                response = await client.get(f"/api/tasks/{task['task_id']}/results", params=params)
                assert response.json()["total"] == 1
    if managed:
        assert not await ctx.save("xhs", {"note_id": "one", "ip_location": "辽宁"})
        assert (await repo.get_task(task["task_id"]))["content_count"] == 1


@pytest.mark.asyncio
async def test_standalone_refresh_keeps_prior_ip_and_accepts_later_region(repo, monkeypatch):
    monkeypatch.setattr(implementation, "get_session", repo.sessions.begin)
    monkeypatch.delenv("MEDIACRAWLER_LEASE", raising=False)
    db_store = implementation.XhsDbStoreImplement()
    for model, save, item in (
        (XhsNote, db_store.store_content, {"note_id": "one", "title": "玄凤"}),
        (XhsNoteComment, db_store.store_comment, {"comment_id": "reply", "note_id": "one", "content": "驱虫"}),
    ):
        await save({**item, "ip_location": "辽宁"})
        await save({**item, "ip_location": ""})
        async with repo.sessions() as db:
            row = await db.scalar(select(model))
            assert row.ip_location == "辽宁" and row.province == "辽宁省"
        await save({**item, "ipLocation": "吉林"})
        async with repo.sessions() as db:
            row = await db.scalar(select(model))
            assert row.ip_location == "吉林" and row.province == "吉林省" and row.city is None


@pytest.mark.asyncio
async def test_other_task_missing_ip_preserves_existing_canonical_region(repo, monkeypatch):
    for round_number, metadata in enumerate(({"ip_location": "辽宁"}, {})):
        task = await draft(repo, targets=["玄凤"])
        await repo.action(task["task_id"], "start")
        claim = await repo.claim_shard(f"worker-{round_number}")
        monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
        assert await ctx.save("xhs", {"note_id": "one", "title": "玄凤", **metadata})
        await repo.finish(claim["lease_token"], "completed")
    async with repo.sessions() as db:
        row = await db.scalar(select(XhsNote))
        assert row.ip_location == "辽宁" and row.province == "辽宁省" and row.city is None


@pytest.mark.parametrize("legacy_column", [False, True])
def test_migration_adds_column_backfills_available_evidence_and_preserves_places(tmp_path, legacy_column):
    engine = create_engine("sqlite:///" + str(tmp_path / "legacy.db"))
    with engine.begin() as connection:
        for name in ("xhs_note", "xhs_note_comment"):
            suffix = ", ip_location TEXT" if legacy_column else ""
            connection.execute(text(f"CREATE TABLE {name} (id INTEGER PRIMARY KEY, province TEXT, city TEXT, region_source TEXT, region_evidence TEXT{suffix})"))
            connection.execute(text(f"INSERT INTO {name} (id) VALUES (1)"))
            connection.execute(text(f"INSERT INTO {name} (id,province,city,region_source) VALUES (2,'广东省','佛山市','place')"))
            if legacy_column:
                connection.execute(text(f"UPDATE {name} SET ip_location='辽宁'"))
        from database.task_models import Base
        Base.metadata.create_all(connection)
        command.stamp(configuration(connection), "20261207_task_schedule_01")
        upgrade(connection)
        upgrade(connection)
        for name in ("xhs_note", "xhs_note_comment"):
            assert "ip_location" in {c["name"] for c in inspect(connection).get_columns(name)}
            fields = connection.execute(text(f"SELECT province,city,region_source FROM {name} WHERE id=1")).one()
            assert fields == (("辽宁省", None, "ip_location") if legacy_column else (None, None, None))
            assert connection.execute(text(f"SELECT province,city FROM {name} WHERE id=2")).one() == ("广东省", "佛山市")
    engine.dispose()
