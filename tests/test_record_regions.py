"""Region labels through collection, migration, list, task query and export entry points."""

import importlib
import json

import httpx
import pytest
from alembic import command
from sqlalchemy import create_engine, inspect, select, text

import config
from api.main import app
from api.services.task_results import RESULT_TABLES
from config.regions import REGION_FIELDS, note_region
from config.task_filters import content_log_title
from database import task_mapping as ctx
from database.migrate import configuration, upgrade, up_to_date
from tests.test_task_queue import repo, draft


@pytest.mark.parametrize("item,province,city,source", [
    ({"location": "佛山·西海小学"}, "广东省", "佛山市", "place"),
    ({"poi": {"name": "西海小学", "province": "广东", "city": "佛山"}}, "广东省", "佛山市", "place"),
    ({"app_location_label": "佛山·西海小学", "title": "深圳寻鸟"}, "广东省", "佛山市", "app_location"),
    ({"title": "广州捡到鹦鹉", "desc": "广州天河寻找失主"}, "广东省", "广州市", "content"),
    ({"content": "上海捡到小鸟"}, "上海市", "上海市", "content"),
    ({"content_text": "吉林省捡到小鸟"}, "吉林省", None, "content"),
    ({"content": "吉林捡到小鸟"}, "吉林省", None, "content"),
    ({"poi": {"city": "吉林"}}, "吉林省", "吉林市", "place"),
    ({"text": "北京市朝阳区捡到鹦鹉"}, "北京市", "北京市", "content"),
    ({"content": "青海省海南藏族自治州"}, "青海省", "海南藏族自治州", "content"),
    ({"content": "佛山到深圳都在找"}, "广东省", None, "content"),
    ({"desc": "北京上海都在找"}, None, None, None),
    ({"desc": "它像东方的朝阳一样漂亮"}, None, None, None),
    ({"location": "西海小学", "source_keyword": "佛山", "nickname": "广州", "ip_location": "广东"}, "广东省", None, "ip_location"),
    ({"title": "养玄凤的崩溃瞬间…", "ip_location": "辽宁"}, "辽宁省", None, "ip_location"),
    ({"ipLocation": "IP属地：吉林"}, "吉林省", None, "ip_location"),
    ({"ip_location": "海南"}, "海南省", None, "ip_location"),
    ({"ip_location": "北京"}, "北京市", "北京市", "ip_location"),
    ({"ip_location": "内蒙古"}, "内蒙古自治区", None, "ip_location"),
    ({"ip_location": "美国"}, None, None, None),
    ({"title": "广州寻鸟", "ip_location": "辽宁"}, "广东省", "广州市", "content"),
    ({"location": "佛山·西海小学", "ip_location": "辽宁"}, "广东省", "佛山市", "place"),
    ({"desc": "鹦鹉"}, None, None, None),
    ({"content_text": '<a href="https://example.test/北京">广州寻鸟</a>'}, "广东省", "广州市", "content"),
])
def test_region_evidence_and_ambiguity(item, province, city, source):
    result = note_region(item)
    assert set(result) == set(REGION_FIELDS)
    assert (result["province"], result["city"], result["region_source"]) == (province, city, source)


def test_richer_location_survives_omitted_response_and_changes_with_new_place():
    old = {"location": "西海小学", **note_region({"poi": {"province": "广东", "city": "佛山"}})}
    assert note_region({"location": "", "title": "捡到鹦鹉"}, old)["city"] == "佛山市"
    old["app_location_label"] = "佛山·西海小学"
    assert note_region({"location": "上海市"}, old)["city"] == "上海市"


@pytest.mark.parametrize("item,expected", [
    ({"title": "捡到\r\n鹦鹉\x1b[31m\x00"}, "捡到 鹦鹉"),
    ({"desc": "寻找失主"}, "寻找失主"),
    ({}, "无标题"),
    ({"title": "鸟" * 201}, "鸟" * 200 + "…"),
])
def test_filtered_title_is_readable_and_single_line(item, expected):
    assert content_log_title(item) == expected


async def collect_pair(platform):
    title, comment = "佛山捡到鹦鹉", "我在深圳见过"
    if platform == "xhs":
        import store.xhs as store
        await store.update_xhs_note({"note_id": "one", "title": title})
        await store.update_xhs_note_comment("one", {"id": "reply", "content": comment})
    elif platform == "dy":
        import store.douyin as store
        await store.update_douyin_aweme({"aweme_id": "one", "desc": title})
        await store.update_dy_aweme_comment("one", {"aweme_id": "one", "cid": "reply", "text": comment})
    elif platform == "wb":
        import store.weibo as store
        date = "Mon Nov 23 10:00:00 +0800 2026"
        await store.update_weibo_note({"mblog": {"id": "one", "text": title, "created_at": date}})
        await store.update_weibo_note_comment("one", {"id": "reply", "text": comment, "created_at": date})
    elif platform == "tieba":
        import store.tieba as store
        from model.m_baidu_tieba import TiebaNote, TiebaComment
        common = {"note_id": "one", "note_url": "", "tieba_name": "", "tieba_link": ""}
        await store.update_tieba_note(TiebaNote(**common, title=title))
        await store.update_tieba_note_comment("one", TiebaComment(**common, tieba_id="", comment_id="reply", content=comment))
    elif platform == "ks":
        import store.kuaishou as store
        await store.update_kuaishou_video({"photo": {"id": "one", "caption": title}})
        await store.update_ks_video_comment("one", {"comment_id": "reply", "content": comment})
    elif platform == "bili":
        import store.bilibili as store
        await store.update_bilibili_video({"View": {"aid": "one", "title": title, "owner": {}, "stat": {"like": 0}}})
        await store.update_bilibili_video_comment("one", {"rpid": "reply", "content": {"message": comment}, "member": {}})
    else:
        import store.zhihu as store
        from model.m_zhihu import ZhihuContent, ZhihuComment
        await store.update_zhihu_content(ZhihuContent(content_id="one", title=title))
        await store.update_zhihu_content_comment(ZhihuComment(content_id="one", comment_id="reply", content=comment))


@pytest.mark.parametrize("platform", list(RESULT_TABLES))
@pytest.mark.asyncio
async def test_all_platform_collection_database_query_and_export(repo, monkeypatch, platform):
    module = {"dy": "douyin", "wb": "weibo", "bili": "bilibili", "ks": "kuaishou"}.get(platform, platform)
    implementation = importlib.import_module(f"store.{module}._store_impl")
    monkeypatch.setattr(implementation, "get_session", repo.sessions.begin)
    monkeypatch.setattr(config, "SAVE_DATA_OPTION", "sqlite")
    monkeypatch.delenv("MEDIACRAWLER_LEASE", raising=False)
    await collect_pair(platform)
    await collect_pair(platform)  # Normal update paths must retain labels too.
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        for kind, city in (("content", "佛山市"), ("comments", "深圳市")):
            params = {"platform": platform, "kind": kind, "province": "广东省", "city": city}
            response = await client.get("/api/data/records", params=params)
            assert response.status_code == 200, response.text
            result = response.json()
            assert result["total"] == 1
            assert result["items"][0]["city"] == city
            assert result["items"][0]["region_source"] == "content"
            assert (await client.get("/api/data/records", params={**params, "city": "__unknown__"})).json()["total"] == 0
            exported = await client.get("/api/data/records", params={**params, "format": "csv"})
            assert "province,city,region_source,region_evidence" in exported.text
            assert "广东省" in exported.text and city in exported.text
            options = (await client.get("/api/data/regions", params=params)).json()
            assert options == {"provinces": ["广东省"], "cities": [city]}


@pytest.mark.asyncio
async def test_managed_filter_logs_and_task_region_filters(repo, monkeypatch):
    task = await draft(repo, filters={"keyword_operator": "all", "city": "佛山"}, targets=["鹦鹉"])
    task_id = task["task_id"]
    await repo.action(task_id, "start")
    claim = await repo.claim_shard("qa")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    assert not await ctx.save("xhs", {"note_id": "filtered", "title": "广州小鸟寻找主人"})
    assert await ctx.save("xhs", {"note_id": "accepted", "title": "佛山鹦鹉寻找主人"})
    logs = await repo.logs(task_id)
    assert any("内容 filtered《广州小鸟寻找主人》未通过城市或地点筛选，内容地点及文本未匹配配置地点《佛山》" == row["message"] for row in logs)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get(f"/api/tasks/{task_id}/results?province=广东省&city=佛山市")).json()["total"] == 1
        assert (await client.get(f"/api/tasks/{task_id}/results?city=深圳市")).json()["total"] == 0
        response = await client.get(f"/api/tasks/{task_id}/export?city=佛山市&format=json")
        assert response.json()[0]["province"] == "广东省"


def test_upgrade_backfills_old_tables_and_is_repeatable(tmp_path):
    from database.task_models import Base as TaskBase

    engine = create_engine("sqlite:///" + str(tmp_path / "old.db"))
    with engine.begin() as connection:
        # The stamped revision already includes the task schema.
        TaskBase.metadata.create_all(connection)
        connection.execute(text("CREATE TABLE xhs_note (id INTEGER PRIMARY KEY, note_id TEXT, title TEXT, location TEXT, app_location_label TEXT)"))
        connection.execute(text("INSERT INTO xhs_note VALUES (1, 'old', '鹦鹉', '西海小学', '佛山·西海小学')"))
        connection.execute(text("CREATE TABLE weibo_note_comment (id INTEGER PRIMARY KEY, content TEXT)"))
        connection.execute(text("INSERT INTO weibo_note_comment VALUES (1, '北京捡到小鸟')"))
        command.stamp(configuration(connection), "20261207_verification_01")
    with engine.begin() as connection:
        upgrade(connection)
        assert up_to_date(connection)
        assert connection.execute(text("SELECT province,city,region_source FROM xhs_note")).one() == ("广东省", "佛山市", "app_location")
        assert connection.execute(text("SELECT province,city FROM weibo_note_comment")).one() == ("北京市", "北京市")
        from database.models import Base
        for table in Base.metadata.tables:
            assert set(REGION_FIELDS) <= {c["name"] for c in inspect(connection).get_columns(table)}
        upgrade(connection)
    engine.dispose()


@pytest.mark.asyncio
async def test_dynamic_regions_and_unsupported_combinations(repo, monkeypatch):
    import store.bilibili as store
    import store.bilibili._store_impl as implementation

    monkeypatch.setattr(implementation, "get_session", repo.sessions.begin)
    monkeypatch.setattr(config, "SAVE_DATA_OPTION", "sqlite")
    await store.update_bilibili_creator_dynamic({}, {
        "dynamic_id": "dynamic", "text": "广州寻鸟", "type": "text", "pub_ts": 0,
        "total_comments": 0, "total_forwards": 0, "total_liked": 0,
    })
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/api/data/records?platform=bili&kind=dynamics&city=广州市")
        assert response.status_code == 200
        assert response.json()["total"] == 1
        assert response.json()["items"][0]["province"] == "广东省"
        assert (await client.get("/api/data/records?platform=xhs&kind=dynamics")).status_code == 422


@pytest.mark.asyncio
async def test_csv_new_region_columns_preserve_existing_rows_and_column_order(tmp_path, monkeypatch):
    import csv
    import asyncio
    from tools.async_file_writer import AsyncFileWriter

    monkeypatch.setattr(config, "SAVE_DATA_PATH", str(tmp_path))
    monkeypatch.setattr(config, "ENABLE_GET_WORDCLOUD", False)
    writer = AsyncFileWriter("xhs", "search")
    await writer.write_to_csv({"title": "old", "note_id": "old"}, "contents")
    await asyncio.gather(*(
        AsyncFileWriter("xhs", "search").write_to_csv({"note_id": str(i), "title": "佛山", **note_region({"title": "佛山"})}, "contents")
        for i in range(3)
    ))
    with open(writer._get_file_path("csv", "contents"), encoding="utf-8-sig", newline="") as source:
        rows = list(csv.DictReader(source))
    assert len(rows) == 4
    assert rows[0]["title"] == rows[0]["note_id"] == "old"
    assert all(row["province"] == "广东省" and row["city"] == "佛山市" for row in rows[1:])


@pytest.mark.asyncio
async def test_standalone_counter_updates_keep_regions_consistent_with_saved_text(repo, monkeypatch):
    from store.xhs._store_impl import XhsDbStoreImplement
    import store.xhs._store_impl as implementation
    from database.models import XhsNote, XhsNoteComment

    monkeypatch.setattr(implementation, "get_session", repo.sessions.begin)
    monkeypatch.delenv("MEDIACRAWLER_LEASE", raising=False)
    store = XhsDbStoreImplement()
    await store.store_content({"note_id": "one", "title": "广州捡到小鸟"})
    await store.store_comment({"note_id": "one", "comment_id": "reply", "content": "广州见过"})
    await store.store_content({"note_id": "one", "title": "深圳捡到小鸟", "liked_count": 2})
    await store.store_comment({"note_id": "one", "comment_id": "reply", "content": "深圳见过", "like_count": 2})
    async with repo.sessions() as db:
        for model in (XhsNote, XhsNoteComment):
            row = await db.scalar(select(model))
            assert row.city == "广州市"
    await store.store_content({"note_id": "one", "location": "上海市"})
    async with repo.sessions() as db:
        row = await db.scalar(select(XhsNote))
        assert row.city == "上海市" and row.region_source == "place"
