# -*- coding: utf-8 -*-

import json
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from tenacity import RetryError

from media_platform.xhs.client import XiaoHongShuClient
from media_platform.xhs.exception import (
    AuthenticationError, IPBlockError, PlatformAccessError,
    RateLimitError, VerificationRequiredError,
)


class FakeAsyncClient:
    def __init__(self, request_impl):
        self.request_impl = request_impl

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        return False

    async def request(self, *args, **kwargs):
        return await self.request_impl(*args, **kwargs)

    async def get(self, url, **kwargs):
        return await self.request_impl("GET", url, **kwargs)


def make_client():
    client = XiaoHongShuClient(
        headers={"Cookie": "web_session=test"},
        playwright_page=object(),
        cookie_dict={},
    )
    client._refresh_proxy_if_expired = AsyncMock()
    return client


@pytest.mark.asyncio
@pytest.mark.parametrize("status_code", [401, 403, 429])
async def test_raw_response_rejects_access_http_status(monkeypatch, status_code):
    calls = 0

    async def request_impl(method, url, **kwargs):
        nonlocal calls
        calls += 1
        return httpx.Response(
            status_code,
            text="blocked",
            request=httpx.Request(method, url),
        )

    monkeypatch.setattr(
        "media_platform.xhs.client.make_async_client",
        lambda **kwargs: FakeAsyncClient(request_impl),
    )

    with pytest.raises(PlatformAccessError):
        await make_client().request(
            "GET", "https://www.xiaohongshu.com/user/profile/test", return_response=True
        )

    assert calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("code", "expected_exception", "return_response"),
    [
        (300011, PlatformAccessError, True),
        ("300011", PlatformAccessError, False),
        (300012, IPBlockError, True),
        ("300012", IPBlockError, False),
    ],
)
async def test_raw_response_rejects_known_business_block(
    monkeypatch, code, expected_exception, return_response
):
    calls = 0

    async def request_impl(method, url, **kwargs):
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            json={"success": False, "code": code, "msg": "blocked"},
            request=httpx.Request(method, url),
        )

    monkeypatch.setattr(
        "media_platform.xhs.client.make_async_client",
        lambda **kwargs: FakeAsyncClient(request_impl),
    )

    with pytest.raises(expected_exception):
        await make_client().request(
            "GET",
            "https://www.xiaohongshu.com/explore/test",
            return_response=return_response,
        )

    assert calls == 1


@pytest.mark.asyncio
async def test_raw_response_keeps_successful_html(monkeypatch):
    async def request_impl(method, url, **kwargs):
        return httpx.Response(
            200,
            text="<html>ok</html>",
            request=httpx.Request(method, url),
        )

    monkeypatch.setattr(
        "media_platform.xhs.client.make_async_client",
        lambda **kwargs: FakeAsyncClient(request_impl),
    )

    result = await make_client().request(
        "GET", "https://www.xiaohongshu.com/explore/test", return_response=True
    )

    assert result == "<html>ok</html>"


@pytest.mark.asyncio
async def test_successful_json_keeps_raw_and_parsed_return_modes(monkeypatch):
    calls = 0

    async def request_impl(method, url, **kwargs):
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            json={"success": True, "data": {"id": "test"}},
            request=httpx.Request(method, url),
        )

    monkeypatch.setattr(
        "media_platform.xhs.client.make_async_client",
        lambda **kwargs: FakeAsyncClient(request_impl),
    )
    client = make_client()

    raw_result = await client.request(
        "GET", "https://www.xiaohongshu.com/explore/test", return_response=True
    )
    parsed_result = await client.request(
        "GET", "https://edith.xiaohongshu.com/api/test"
    )

    assert json.loads(raw_result) == {"success": True, "data": {"id": "test"}}
    assert parsed_result == {"id": "test"}
    assert calls == 2


@pytest.mark.asyncio
async def test_html_detail_does_not_multiply_transport_retries(monkeypatch):
    calls = 0

    async def request_impl(method, url, **kwargs):
        nonlocal calls
        calls += 1
        raise httpx.ReadTimeout("timed out", request=httpx.Request(method, url))

    monkeypatch.setattr(
        "media_platform.xhs.client.make_async_client",
        lambda **kwargs: FakeAsyncClient(request_impl),
    )

    with pytest.raises(httpx.ReadTimeout):
        await make_client().get_note_by_id_from_html(
            "test", xsec_source="pc_search", xsec_token="token"
        )

    assert calls == 3


@pytest.mark.asyncio
async def test_html_detail_does_not_retry_parse_failures():
    client = make_client()
    client.request = AsyncMock(return_value="<html>incomplete</html>")
    client._extractor.extract_note_detail_from_html = Mock(
        side_effect=ValueError("incomplete initial state")
    )

    with pytest.raises(ValueError):
        await client.get_note_by_id_from_html(
            "test", xsec_source="pc_search", xsec_token="token"
        )

    assert client.request.await_count == 1
    assert client._extractor.extract_note_detail_from_html.call_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("managed_run", [False, True])
@pytest.mark.parametrize("status,error", [
    (401, AuthenticationError), (403, PlatformAccessError), (429, RateLimitError),
    (461, VerificationRequiredError), (471, VerificationRequiredError),
])
async def test_access_status_keeps_reason_without_retries_or_sensitive_headers(
    monkeypatch, managed_run, status, error, caplog
):
    monkeypatch.setattr("media_platform.xhs.client.managed.active", lambda: managed_run)
    monkeypatch.setattr("media_platform.xhs.client.managed.boundary", AsyncMock())
    monkeypatch.setattr("media_platform.xhs.client.RequestGuard.before_request", AsyncMock())
    monkeypatch.setattr("media_platform.xhs.client.RequestGuard.record", AsyncMock())
    monkeypatch.setattr("media_platform.xhs.client.RequestGuard.limited", AsyncMock(
        side_effect=RateLimitError("XHS request blocked with HTTP 429", status_code=429)))
    request = AsyncMock(return_value=httpx.Response(
        status,
        json={"success": True, "code": 0},
        headers={"Verifytype": "slide", "Verifyuuid": "private-verification-session"},
    ))
    monkeypatch.setattr("media_platform.xhs.client.make_async_client",
                        lambda **kwargs: FakeAsyncClient(request))
    with pytest.raises(error) as caught:
        await make_client().request("POST", "https://edith.xiaohongshu.com/api/sns/web/v1/search/notes")
    assert type(caught.value) is error
    assert caught.value.status_code == status
    assert "private-verification-session" not in str(caught.value) + caplog.text
    request.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("status,error", [
    (401, None), (403, PlatformAccessError), (429, RateLimitError),
    (461, VerificationRequiredError), (471, VerificationRequiredError),
])
async def test_login_probe_preserves_access_restrictions(monkeypatch, status, error):
    request = AsyncMock(return_value=httpx.Response(status, json={"success": False}))
    monkeypatch.setattr("media_platform.xhs.client.make_async_client",
                        lambda **kwargs: FakeAsyncClient(request))
    client = make_client()
    client._pre_headers = AsyncMock(return_value={})
    if error:
        with pytest.raises(error):
            await client.pong()
    else:
        assert await client.pong() is False
    request.assert_awaited_once()
