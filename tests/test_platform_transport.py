from tools.platform_errors import PlatformTransportError, browser_transport_message


def test_browser_transport_message_hides_playwright_internal_frame():
    message, category = browser_transport_message(
        "dy",
        "Page.goto: net::ERR_CONNECTION_RESET at https://www.douyin.com/\n"
        "at async /playwright/_impl/_connection.py:58",
    )

    assert message == "抖音页面连接被远端重置，请检查网络出口或平台可用性"
    assert category == "connection_reset"
    assert "zones.py" not in message


def test_platform_transport_error_keeps_only_public_reason():
    error = PlatformTransportError(
        "抖音页面连接超时，请检查网络出口或平台可用性",
        platform="dy",
        category="connection_timeout",
    )

    assert str(error) == error.public_reason
    assert error.platform == "dy"
    assert error.category == "connection_timeout"
