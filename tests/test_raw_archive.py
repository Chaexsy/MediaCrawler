"""Lossless response retention before parsing, filters, retries and deduplication."""
import asyncio
import base64
import importlib
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from sqlalchemy import select

from api.main import app
from database import raw_archive, task_mapping
from database.raw_models import RawResponse
from tests.test_task_queue import repo, draft


@pytest.fixture(autouse=True)
def archive_directory(tmp_path, monkeypatch):
    monkeypatch.setenv("MEDIACRAWLER_RAW_DIR", str(tmp_path / "raw"))
    monkeypatch.delenv("MEDIACRAWLER_LEASE", raising=False)
    token = raw_archive.collection_context.set(None)
    yield
    raw_archive.collection_context.reset(token)


async def records(repo):
    async with repo.sessions() as db:
        return list(await db.scalars(select(RawResponse).order_by(RawResponse.captured_at)))


@pytest.mark.asyncio
async def test_full_bytes_all_fields_versions_and_encrypted_files(repo):
    body = b'{"nested":{"future":[1,null,true]},"nickname":"full","user_id":"public-id"}\xff\x00'
    ids = await asyncio.gather(*(raw_archive.capture("xhs", "GET", "https://example.test/detail?token=private", value,
        status=200, headers=[("Set-Cookie", "secret-one"), ("Set-Cookie", "secret-two")]) for value in (body, body, b"changed")))
    assert len(set(ids)) == 3
    rows = await records(repo)
    restored = []
    for row in rows:
        assert "token" not in row.endpoint
        assert row.archive_encoding == "fernet+gzip"
        archived = (raw_archive.archive_root() / row.archive_path).read_bytes()
        assert b"secret-one" not in archived and b"public-id" not in archived
        payload, original = raw_archive.read_archive(row)
        assert payload["headers"] == [["Set-Cookie", "secret-one"], ["Set-Cookie", "secret-two"]]
        assert payload["url"].endswith("token=private")
        restored.append(original)
    assert sorted(restored) == sorted([body, body, b"changed"])


@pytest.mark.asyncio
async def test_task_attribution_survives_filtering_duplicates_pause_and_task_deletion(repo, monkeypatch):
    task = await draft(repo, targets=["鹦鹉"], filters={"city": "广州"})
    await repo.action(task["task_id"], "start")
    claim = await repo.claim_shard("raw-qa")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    raw_archive.collection_context.set(dict(task_id=task["task_id"], shard_id=claim["shard_id"],
                                           account_id=claim["account_id"], run_number=1))
    body = json.dumps({"note_id": "filtered", "title": "上海小鸟", "future": {"coordinates": [121, 31]}}).encode()
    await raw_archive.capture("xhs", "POST", "https://example.test/search", body)
    assert not await task_mapping.save("xhs", {"note_id": "filtered", "title": "上海小鸟"})
    assert await task_mapping.save("xhs", {"note_id": "kept", "title": "广州小鸟"})
    assert not await task_mapping.save("xhs", {"note_id": "kept", "title": "广州小鸟"})
    await repo.action(task["task_id"], "pause")
    # A response already received during pause still must be saved before control exits.
    await raw_archive.capture("xhs", "POST", "https://example.test/search", body)
    await repo.finish(claim["lease_token"], "interrupted")
    rows = await records(repo)
    assert len(rows) == 2
    assert all(r.task_id == task["task_id"] and r.shard_id == claim["shard_id"] for r in rows)
    from api.services.task_deletion import remove
    await remove(repo, task["task_id"], delete_task=True)
    assert len(await records(repo)) == 2
    assert raw_archive.read_archive(rows[0])[1] == body


@pytest.mark.asyncio
async def test_api_full_download_metadata_preview_limits_and_platform_filter(repo):
    body = ("辽宁🌿" * 25000).encode() + b"\xff"
    rid = await raw_archive.capture("xhs", "GET", "https://example.test/note?secret=value", body, status=200)
    await raw_archive.capture("wb", "GET", "https://example.test/note", b"other", status=200)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        listing = (await client.get("/api/data/raw-responses?platform=xhs")).json()
        assert listing["total"] == 1 and "secret" not in str(listing)
        response = await client.get(f"/api/data/raw-responses/{rid}")
        assert response.content == body
        assert response.headers["content-type"] == "application/octet-stream"
        assert response.headers["content-disposition"].startswith("attachment;")
        envelope = (await client.get(f"/api/data/raw-responses/{rid}?format=envelope")).json()
        assert base64.b64decode(envelope["body_base64"]) == body
        preview = (await client.get(f"/api/data/raw-responses/{rid}?format=preview")).json()
        assert preview["truncated"] and preview["body_size"] == len(body)
        assert (await client.get("/api/data/raw-responses?platform=wrong")).status_code == 422


@pytest.mark.asyncio
async def test_storage_failure_is_fatal_and_cannot_advance_crawler(repo, monkeypatch):
    def fail(*args):
        raise OSError("disk full")
    monkeypatch.setattr(raw_archive, "_write_archive", fail)
    with pytest.raises(raw_archive.RawArchiveError):
        await raw_archive.capture("xhs", "GET", "https://example.test", b"must save")
    assert not await records(repo)


@pytest.mark.asyncio
async def test_index_outage_retains_archive_and_supports_idempotent_recovery(repo, monkeypatch):
    original = repo.ensure_schema
    monkeypatch.setattr(repo, "ensure_schema", AsyncMock(side_effect=OSError("offline")))
    with pytest.raises(raw_archive.RawArchiveError):
        await raw_archive.capture("xhs", "GET", "https://example.test", b"already received")
    assert len(list(raw_archive.archive_root().rglob("*.raw"))) == 1
    monkeypatch.setattr(repo, "ensure_schema", original)
    assert await raw_archive.rebuild_index() == 1
    assert await raw_archive.rebuild_index() == 0
    row, = await records(repo)
    assert raw_archive.read_archive(row)[1] == b"already received"


@pytest.mark.asyncio
async def test_cli_without_key_still_saves_complete_response(repo, monkeypatch):
    monkeypatch.delenv("MEDIACRAWLER_SESSION_KEY", raising=False)
    await raw_archive.capture("zhihu", "GET", "https://example.test", b"raw", status=200)
    row, = await records(repo)
    assert row.archive_encoding == "gzip" and raw_archive.read_archive(row)[1] == b"raw"


class FakeClient:
    def __init__(self, response):
        self.response = response

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def request(self, *args, **kwargs):
        return self.response

    async def get(self, *args, **kwargs):
        return self.response


ADAPTERS = [
    ("xhs", "xhs", "XiaoHongShuClient", {"success": True, "data": {"items": []}}),
    ("dy", "douyin", "DouYinClient", {"status_code": 0, "data": []}),
    ("wb", "weibo", "WeiboClient", {"ok": 1, "data": {"cards": []}}),
    ("tieba", "tieba", "BaiduTieBaClient", {"error_code": 0, "data": {}}),
    ("bili", "bilibili", "BilibiliClient", {"code": 0, "data": {}}),
    ("ks", "kuaishou", "KuaiShouClient", {"data": {}}),
    ("zhihu", "zhihu", "ZhiHuClient", {"data": []}),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("platform,module_name,class_name,payload", ADAPTERS)
async def test_all_seven_clients_archive_complete_envelope_before_field_extraction(repo, monkeypatch, platform, module_name, class_name, payload):
    module = importlib.import_module(f"media_platform.{module_name}.client")
    payload = {**payload, "unknown_future_field": {"author": {"user_id": "123", "avatar": "full-url"}, "ip_location": "辽宁"}}
    response = httpx.Response(200, json=payload, request=httpx.Request("GET", "https://example.test/search"))
    kwargs = {"headers": {}, "playwright_page": AsyncMock()}
    if platform != "tieba":
        kwargs["cookie_dict"] = {}
        monkeypatch.setattr(module, "make_async_client", lambda **kwargs: FakeClient(response))
    client = getattr(module, class_name)(**kwargs)
    client._refresh_proxy_if_expired = AsyncMock()
    if platform == "tieba":
        client._sync_request = Mock(return_value=response)
    if platform == "xhs":
        client.request_guard.before_request = AsyncMock()
    await client.request("GET", "https://example.test/search")
    row, = await records(repo)
    assert row.platform == platform
    assert raw_archive.read_archive(row)[1] == response.content
    assert json.loads(raw_archive.read_archive(row)[1]) == payload


@pytest.mark.asyncio
async def test_xhs_error_html_and_share_page_are_preserved(repo, monkeypatch):
    from media_platform.xhs import client as module
    from media_platform.xhs.exception import VerificationRequiredError
    response = httpx.Response(461, content=b'<html>challenge and original fields</html>', request=httpx.Request('GET', 'https://example.test'))
    monkeypatch.setattr(module, "make_async_client", lambda **kwargs: FakeClient(response))
    client = module.XiaoHongShuClient(headers={}, playwright_page=AsyncMock(), cookie_dict={})
    client._refresh_proxy_if_expired = AsyncMock()
    client.request_guard.before_request = AsyncMock()
    with pytest.raises(VerificationRequiredError):
        await client._request_once('GET', 'https://example.test')
    row, = await records(repo)
    assert row.status_code == 461 and raw_archive.read_archive(row)[1] == response.content
    original = b'<script>window.__INITIAL_STATE__={"untouched":true}</script>'
    share = SimpleNamespace(body=AsyncMock(return_value=original), headers_array=[{"name": "content-type", "value": "text/html"}],
                            headers={"content-type": "text/html"}, url="https://www.xiaohongshu.com/discovery/item/" + "a" * 24,
                            status=200, text=AsyncMock(return_value=original.decode()), dispose=AsyncMock())
    client.playwright_page.request.get.return_value = share
    await client.get_share_metadata('a' * 24, 'app_share', 'token')
    rows = await records(repo)
    assert len(rows) == 2 and raw_archive.read_archive(rows[-1])[1] == original
    share.dispose.assert_awaited_once()


@pytest.mark.asyncio
async def test_tieba_browser_fetch_retains_bytes_before_json_parsing(repo):
    from media_platform.tieba.client import BaiduTieBaClient
    payload = {"error_code": 0, "data": {"new": [None, "辽宁"]}}
    body = json.dumps(payload, ensure_ascii=False).encode()
    page = SimpleNamespace(url="https://tieba.baidu.com", evaluate=AsyncMock(return_value={
        "status": 200, "text": body.decode(), "body_base64": base64.b64encode(body).decode(),
        "headers": [["content-type", "application/json"]],
    }))
    client = BaiduTieBaClient(playwright_page=page)
    assert await client._fetch_json_by_browser('/test') == payload
    row, = await records(repo)
    assert raw_archive.read_archive(row)[1] == body and row.source_kind == 'browser_fetch'


@pytest.mark.asyncio
async def test_kuaishou_rest_weibo_detail_and_xhs_login_bypass_paths(repo, monkeypatch):
    from media_platform.kuaishou import client as ks
    from media_platform.weibo import client as wb
    from media_platform.xhs import client as xhs

    response = httpx.Response(200, json={"result": 1, "untouched": "完整", "success": True}, request=httpx.Request('POST', 'https://example.test/rest'))
    monkeypatch.setattr(ks, 'make_async_client', lambda **kwargs: FakeClient(response))
    monkeypatch.setattr(ks, 'get_ks_sign_from_playwright', AsyncMock(return_value='sign'))
    client = ks.KuaiShouClient(headers={}, playwright_page=AsyncMock(), cookie_dict={})
    client._refresh_proxy_if_expired = AsyncMock()
    await client.request_rest_v2('/comments', {})
    await client.request_rest_v2_signed('/search', {})
    monkeypatch.setattr(xhs, 'make_async_client', lambda **kwargs: FakeClient(response))
    client = xhs.XiaoHongShuClient(headers={}, playwright_page=AsyncMock(), cookie_dict={})
    client._pre_headers = AsyncMock(return_value={})
    client.request_guard.before_request = AsyncMock()
    await client.query_self()
    html = b'<html>var $render_data = [{"status":{"id":"one","future":"full"}}][0]</html>'
    detail = httpx.Response(200, content=html, request=httpx.Request('GET', 'https://example.test/detail'))
    monkeypatch.setattr(wb, 'make_async_client', lambda **kwargs: FakeClient(detail))
    client = wb.WeiboClient(headers={}, playwright_page=AsyncMock(), cookie_dict={})
    assert (await client.get_note_info_by_id('one'))['mblog']['future'] == 'full'
    rows = await records(repo)
    assert [r.platform for r in rows] == ['ks', 'ks', 'xhs', 'wb']
    assert [raw_archive.read_archive(row)[1] for row in rows] == [response.content] * 3 + [html]


@pytest.mark.asyncio
async def test_redirect_bodies_and_repeated_headers_are_preserved(repo):
    first = httpx.Response(302, content=b'redirect body', headers=[('Set-Cookie', 'one'), ('Set-Cookie', 'two')],
                           request=httpx.Request('GET', 'https://example.test/short'))
    last = httpx.Response(200, content=b'final body', request=httpx.Request('GET', 'https://example.test/long'), history=[first])
    await raw_archive.capture_http('dy', 'GET', 'https://example.test/short', last)
    first_row, last_row = await records(repo)
    payload, body = raw_archive.read_archive(first_row)
    assert body == b'redirect body' and first_row.status_code == 302
    assert [value for key, value in payload['headers'] if key.lower() == 'set-cookie'] == ['one', 'two']
    assert raw_archive.read_archive(last_row)[1] == b'final body'
