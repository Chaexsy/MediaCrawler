from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from media_platform.douyin.exception import LoginError
from media_platform.douyin.login import DouYinLogin


@pytest.mark.asyncio
async def test_douyin_qr_login_tries_compatible_selectors(monkeypatch):
    find_qr = AsyncMock(side_effect=["", "test-qr"])
    show_qr = Mock()
    monkeypatch.setattr("media_platform.douyin.login.utils.find_login_qrcode", find_qr)
    monkeypatch.setattr("media_platform.douyin.login.utils.show_qrcode", show_qr)
    monkeypatch.setattr("media_platform.douyin.login.asyncio.sleep", AsyncMock())

    login = DouYinLogin("qrcode", MagicMock(), MagicMock())
    await login.login_by_qrcode()

    assert find_qr.await_count == 2
    assert find_qr.await_args_list[0].kwargs["timeout"] == 15000
    assert find_qr.await_args_list[1].kwargs["selector"] == "#animate_qrcode_container img"
    show_qr.assert_called_once_with("test-qr")


@pytest.mark.asyncio
async def test_douyin_qr_login_reports_missing_qr(monkeypatch):
    monkeypatch.setattr(
        "media_platform.douyin.login.utils.find_login_qrcode",
        AsyncMock(return_value=""),
    )

    login = DouYinLogin("qrcode", MagicMock(), MagicMock())
    with pytest.raises(LoginError, match="二维码未加载"):
        await login.login_by_qrcode()
