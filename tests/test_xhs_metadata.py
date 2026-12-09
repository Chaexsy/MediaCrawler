"""XHS display metadata forwarded from note, HTML and comment responses."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from media_platform.xhs.client import XiaoHongShuClient
from media_platform.xhs.core import XiaoHongShuCrawler
from media_platform.xhs.exception import PlatformAccessError
from media_platform.xhs.extractor import XiaoHongShuExtractor, extract_share_location, extract_share_metadata
from config.regions import public_ip_location
import store.xhs as xhs


@pytest.mark.parametrize(("note", "expected"), [
    ({"location": "上海市浦东新区"}, "上海市浦东新区"),
    ({"poi_info": {"name": "外滩"}}, "外滩"),
    ({"location": {"title": "西湖"}}, "西湖"),
    ({"tag_list": [{"type": "topic", "name": "旅行"}, {"type": "location", "name": "西湖"}]}, "西湖"),
    ({"poiInfo": {"latitude": 31.0, "longitude": 121.0}, "ipLocation": "上海"}, ""),
    ({"ip_location": "上海", "tag_list": [{"type": "topic", "name": "外滩"}]}, ""),
])
def test_selected_location(note, expected):
    assert xhs.extract_note_location(note) == expected


@pytest.mark.asyncio
async def test_html_note_and_comment_keep_public_metadata(monkeypatch):
    saved = []

    class Capture:
        async def store_content(self, item):
            saved.append(item)

        async def store_comment(self, item):
            saved.append(item)

    monkeypatch.setattr(xhs.XhsStoreFactory, "create_store", staticmethod(Capture))
    state = {"note": {"noteDetailMap": {"n1": {"note": {
        "noteId": "n1", "user": {"nickName": "完整公开昵称", "userId": "u1"},
        "noteLocation": {"poiName": "西湖"}, "ipLocation": "浙江"
    }}}}}
    html = f"<script>window.__INITIAL_STATE__={json.dumps(state)}</script>"
    await xhs.update_xhs_note(XiaoHongShuExtractor().extract_note_detail_from_html("n1", html))
    await xhs.update_xhs_note_comment("n1", {"id": "c1", "userInfo": {"nickName": "带★号的昵称", "user_id": "u2"}})
    assert saved[0]["nickname"] == "完整公开昵称" and saved[0]["location"] == "西湖"
    assert saved[0]["ip_location"] == "浙江" and saved[0]["province"] == "浙江省"
    assert saved[1]["nickname"] == "带★号的昵称" and saved[1]["creator_hash"]
    assert "location" not in saved[1]


SHARE_NOTE_ID = "a" * 24


def mobile_html(note, other=None):
    state = {"noteData": {"data": {"noteData": note, "commentData": other}}}
    return "<script>window.__INITIAL_STATE__ = " + json.dumps(state, ensure_ascii=False) + ";</script>"


def test_share_poi_is_scoped_to_the_selected_note():
    note = {"noteId": SHARE_NOTE_ID, "poi": {"name": " 西海小学 "}, "ipLocation": "广东"}
    assert extract_share_location(SHARE_NOTE_ID, mobile_html(note)) == "西海小学"
    assert extract_share_location("b" * 24, mobile_html(note)) == ""
    del note["poi"]
    assert extract_share_location(SHARE_NOTE_ID, mobile_html(note, {"poi": {"name": "其他地方"}})) == ""
    assert extract_share_location(SHARE_NOTE_ID, "<script>window.__INITIAL_STATE__=null</script>") == ""
    note["poi"] = {"name": 'Garden "undefined"'}
    html = mobile_html(note).replace('"commentData": null', '"commentData": undefined')
    assert extract_share_location(SHARE_NOTE_ID, html) == 'Garden "undefined"'


@pytest.mark.asyncio
async def test_missing_place_uses_one_share_page_after_detail(monkeypatch):
    from media_platform.xhs import core

    monkeypatch.setattr(core.config, "CRAWLER_MAX_SLEEP_SEC", 0)
    cards = [{"note_id": SHARE_NOTE_ID, "ip_location": "广东"}, {"note_id": SHARE_NOTE_ID, "poi": {"name": "西海小学"}, "ip_location": "广东"}]
    client = AsyncMock()
    client.get_note_by_id.side_effect = cards
    client.get_share_metadata.return_value = {"location": "西海小学", "ip_location": "广东"}
    crawler = XiaoHongShuCrawler()
    crawler.xhs_client = client
    for _ in cards:
        note = await crawler.get_note_detail_async_task(SHARE_NOTE_ID, "app_share", "sample", asyncio.Semaphore(1))
        assert xhs.extract_note_location(note) == "西海小学"
    client.get_share_metadata.assert_awaited_once_with(SHARE_NOTE_ID, "app_share", "sample")


@pytest.mark.parametrize("value,expected", [
    ("辽宁", "辽宁"), (" IP 属地：辽宁 ", "辽宁"), ("美国", "美国"),
    ("辽宁大连", "辽宁大连"), ("未知", ""), ("192.0.2.1", ""), ("2001:db8::1", ""),
    ("", ""), (None, ""), ("<script>辽宁</script>", ""), ("辽" * 65, ""),
])
def test_public_ip_location_normalization(value, expected):
    assert public_ip_location({"ip_location": value}) == expected
    assert public_ip_location({"ipLocation": value}) == expected


def test_share_ip_region_is_scoped_to_selected_note():
    note = {"noteId": SHARE_NOTE_ID, "ipLocation": "辽宁"}
    html = mobile_html(note, {"ipLocation": "浙江"})
    assert extract_share_metadata(SHARE_NOTE_ID, html) == {"ip_location": "辽宁"}
    assert extract_share_metadata("b" * 24, html) == {}


@pytest.mark.asyncio
async def test_missing_ip_region_is_supplemented_without_replacing_place(monkeypatch):
    from media_platform.xhs import core

    monkeypatch.setattr(core.config, "CRAWLER_MAX_SLEEP_SEC", 0)
    crawler = XiaoHongShuCrawler()
    crawler.xhs_client = AsyncMock()
    crawler.xhs_client.get_note_by_id.return_value = {"note_id": SHARE_NOTE_ID, "location": "大连公园"}
    crawler.xhs_client.get_share_metadata.return_value = {"location": "其他地点", "ip_location": "辽宁"}
    note = await crawler.get_note_detail_async_task(SHARE_NOTE_ID, "app_share", "sample", asyncio.Semaphore(1))
    assert note["location"] == "大连公园" and note["ip_location"] == "辽宁"
    crawler.xhs_client.get_share_metadata.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("status, expected", [(200, "西海小学"), (302, ""), (404, ""), (429, None)])
async def test_mobile_request_status_and_session(status, expected):
    response = SimpleNamespace(status=status, headers={"content-type": "text/html"}, dispose=AsyncMock(),
                               text=AsyncMock(return_value=mobile_html({"noteId": SHARE_NOTE_ID, "poi": {"name": "西海小学"}})))
    page = SimpleNamespace(request=SimpleNamespace(get=AsyncMock(return_value=response)))
    client = XiaoHongShuClient(headers={}, playwright_page=page, cookie_dict={})
    if expected is None:
        with pytest.raises(PlatformAccessError):
            await client.get_share_location(SHARE_NOTE_ID, "app_share", "sample")
    else:
        assert await client.get_share_location(SHARE_NOTE_ID, "app_share", "sample") == expected
    call = page.request.get.await_args
    assert call.args == ("https://www.xiaohongshu.com/discovery/item/" + SHARE_NOTE_ID,)
    assert call.kwargs["max_redirects"] == 0 and call.kwargs["params"]["xsec_source"] == "app_share"
    response.dispose.assert_awaited_once()
