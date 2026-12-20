"""Shared access error categories for browser-backed platform clients."""
from httpx import RequestError


PLATFORM_LABELS = {
    "xhs": "小红书",
    "dy": "抖音",
    "wb": "微博",
}


def browser_transport_message(platform, error):
    """Convert a browser navigation error into a safe, actionable message.

    Playwright includes an internal ``zones.py`` frame in its traceback. That
    frame is an implementation detail and does not tell the operator whether
    the platform page was reachable. Keep the public message limited to a
    stable category and the affected platform.
    """
    label = PLATFORM_LABELS.get(platform, platform or "平台")
    text = str(error).lower()
    if "executable doesn't exist" in text or "browsertype.launch" in text:
        detail = "浏览器启动失败，请检查 Playwright 浏览器安装"
        category = "browser"
    elif "err_connection_reset" in text or "connection reset" in text or "recv failure" in text:
        detail = "页面连接被远端重置，请检查网络出口或平台可用性"
        category = "connection_reset"
    elif "err_connection_timed_out" in text or "err_timed_out" in text or "timeout" in text:
        detail = "页面连接超时，请检查网络出口或平台可用性"
        category = "connection_timeout"
    elif "err_name_not_resolved" in text or "could not resolve host" in text:
        detail = "页面域名解析失败，请检查 DNS 配置"
        category = "dns"
    elif "err_proxy_connection_failed" in text or "err_tunnel_connection_failed" in text:
        detail = "代理连接失败，请检查代理配置"
        category = "proxy"
    else:
        detail = "页面导航失败，请检查网络出口或平台可用性"
        category = "navigation"
    return f"{label}{detail}", category


class PlatformTransportError(RequestError):
    """A browser transport failure with a credential-free public diagnosis."""

    def __init__(self, message, *, platform, category):
        super().__init__(message)
        self.platform = platform
        self.category = category
        self.public_reason = message


class SessionTargetUnavailable(RequestError):
    """The new account could not obtain a target's session-bound access metadata."""


class PlatformAccessError(RequestError):
    """authentication, rate-limit, or account-security restriction"""

    def __init__(self, message, *, status_code=None):
        super().__init__(message)
        self.status_code = status_code


class AuthenticationError(PlatformAccessError):
    """The platform rejected the login session."""


class VerificationRequiredError(PlatformAccessError):
    """A challenge and its launch parameters, retained only in the live process."""

    def __init__(self, message, *, status_code=None, headers=None):
        super().__init__(message, status_code=status_code)
        allowed = {"verifyuuid", "verifytype", "verifymsg", "x-biz", "resultpolicy"}
        self.verification_headers = {
            key.lower(): value for key, value in (headers or {}).items()
            if key.lower() in allowed and isinstance(value, str) and len(value) <= 4096
        }

    def verification_url(self, return_url):
        from urllib.parse import urlencode, urlsplit

        origin = urlsplit(return_url)
        if origin.scheme != "https" or origin.hostname not in ("www.xiaohongshu.com", "www.rednote.com"):
            return None
        headers = self.verification_headers
        # A restriction page has no interactive puzzle. Its original request is checked later.
        if headers.get("resultpolicy") == "400":
            return None
        kind, identity = headers.get("verifytype"), headers.get("verifyuuid")
        if not kind or not identity or kind in ("301", "302"):
            return None
        params = {
            "redirectPath": return_url, "callFrom": "web", "appId": "xhs-pc-web",
            "verifyUuid": identity, "verifyType": kind, "verifyBiz": str(self.status_code),
        }
        for source, target in (("x-biz", "biz"), ("verifymsg", "verifyMsg")):
            if headers.get(source):
                params[target] = headers[source]
        return f"{origin.scheme}://{origin.hostname}/web-login/captcha?{urlencode(params)}"


class RateLimitError(PlatformAccessError):
    """The platform temporarily limited the request rate."""
