"""Shared access error categories for browser-backed platform clients."""
from httpx import RequestError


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
