"""Regression coverage for resuming the crawler after QR login."""

import asyncio
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

import config
from media_platform.xhs import core, login
from media_platform.xhs.client import XiaoHongShuClient
from media_platform.xhs.exception import LoginError


@pytest.fixture
def browser_session(monkeypatch):
    monkeypatch.setattr(config, "LOGIN_TYPE", "qrcode")
    monkeypatch.setattr(config, "CRAWLER_TYPE", "search")
    monkeypatch.setattr(config, "ENABLE_IP_PROXY", False)
    monkeypatch.setattr(config, "ENABLE_CDP_MODE", False)
    monkeypatch.setattr(config, "XHS_INTERNATIONAL", False)

    page = MagicMock()
    page.goto = AsyncMock()
    page.url = "https://www.xiaohongshu.com/"
    page.get_by_text.return_value.first.is_visible = AsyncMock(return_value=False)
    page.evaluate = AsyncMock(return_value="Native browser UA")
    browser = MagicMock()
    browser.add_init_script = AsyncMock()
    browser.new_page = AsyncMock(return_value=page)
    browser.cookies = AsyncMock(return_value=[{"name": "web_session", "value": "guest"}])
    monkeypatch.setattr(core, "async_playwright", MagicMock())
    monkeypatch.setattr(login.utils, "find_login_qrcode", AsyncMock(return_value="test-qr"))
    monkeypatch.setattr(login.utils, "show_qrcode", Mock())

    crawler = core.XiaoHongShuCrawler()
    crawler.launch_browser = AsyncMock(return_value=browser)
    crawler.search = AsyncMock()
    return crawler, browser, page


@pytest.mark.asyncio
@pytest.mark.parametrize("session_after_scan", ["guest", "new-session"])
async def test_search_waits_for_current_cookies_to_be_authenticated(
    monkeypatch, browser_session, session_after_scan
):
    crawler, browser, _ = browser_session
    monkeypatch.setattr(login, "LOGIN_POLL_INTERVAL_SECONDS", 0)
    session_cookie = {"name": "web_session", "value": session_after_scan}
    pending_cookie = {"name": "login_state", "value": "pending"}
    confirmed_cookie = {"name": "login_state", "value": "confirmed"}

    def scan_qr(_):
        browser.cookies.return_value = [session_cookie, pending_cookie]

    login.utils.show_qrcode.side_effect = scan_qr
    verified_headers = []

    async def query_self(client):
        header = client.headers["Cookie"]
        verified_headers.append(header)
        crawler.search.assert_not_called()
        if header.endswith("login_state=pending"):
            browser.cookies.return_value = [session_cookie, confirmed_cookie]
        authenticated = header.endswith("login_state=confirmed")
        return {"success": authenticated, "data": {"result": {"success": authenticated}}}

    monkeypatch.setattr(XiaoHongShuClient, "query_self", query_self)
    await asyncio.wait_for(crawler.start(), timeout=3)

    assert verified_headers == [
        "web_session=guest",
        f"web_session={session_after_scan};login_state=pending",
        f"web_session={session_after_scan};login_state=confirmed",
    ]
    assert crawler.xhs_client.cookie_dict["login_state"] == "confirmed"
    assert all(call.kwargs == {"urls": crawler.cookie_urls} for call in browser.cookies.await_args_list)
    crawler.search.assert_awaited_once()


@pytest.mark.asyncio
async def test_platform_network_restriction_stops_login(monkeypatch, browser_session):
    crawler, _, page = browser_session
    query_self = AsyncMock(return_value={"success": False, "code": -104})
    monkeypatch.setattr(XiaoHongShuClient, "query_self", query_self)

    def scan_qr(_):
        page.url = "https://www.xiaohongshu.com/error?error_code=300012"

    login.utils.show_qrcode.side_effect = scan_qr
    with pytest.raises(LoginError, match="300012"):
        await crawler.start()

    query_self.assert_awaited_once()
    crawler.search.assert_not_called()


@pytest.mark.asyncio
async def test_unconfirmed_qr_login_expires_without_search(monkeypatch, browser_session):
    crawler, _, _ = browser_session
    monkeypatch.setattr(login, "QR_LOGIN_WAIT_SECONDS", 0.01)
    query_self = AsyncMock(return_value={"success": False, "code": -104})
    monkeypatch.setattr(XiaoHongShuClient, "query_self", query_self)

    with pytest.raises(LoginError, match="QR code login did not complete"):
        await crawler.start()

    login.utils.show_qrcode.assert_called_once()
    crawler.search.assert_not_called()


@pytest.mark.asyncio
async def test_cookie_login_still_requires_api_confirmation(monkeypatch, browser_session):
    crawler, browser, _ = browser_session
    monkeypatch.setattr(config, "LOGIN_TYPE", "cookie")
    monkeypatch.setattr(config, "COOKIES", "web_session=unverified")
    browser.add_cookies = AsyncMock()
    query_self = AsyncMock(return_value={"success": False, "code": -104})
    monkeypatch.setattr(XiaoHongShuClient, "query_self", query_self)

    with pytest.raises(LoginError, match="without an authenticated API session"):
        await crawler.start()

    browser.add_cookies.assert_awaited_once()
    assert query_self.await_count == 2
    crawler.search.assert_not_called()
