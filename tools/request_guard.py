"""Account-serialized reads and durable, manually reviewed platform restrictions."""
import asyncio
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

import httpx
import config
from database import task_mapping as ctx, task_models as m, raw_archive
from api.services.task_store import get_task_repository, utcnow
from api.services import account_risk
from tools.platform_errors import AuthenticationError, PlatformAccessError, VerificationRequiredError, RateLimitError


class AccountCoolingDown(PlatformAccessError):
    pass


class AccountRateLimitExhausted(PlatformAccessError):
    pass


def retry_seconds(value, attempt=0):
    try:
        seconds = float(value)
    except (TypeError, ValueError):
        try:
            seconds = (parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds()
        except (TypeError, ValueError, OverflowError):
            seconds = (60, 180, 600)[min(attempt, 2)]
    if not 0 < seconds <= 86400:
        seconds = (60, 180, 600)[min(attempt, 2)]
    return max(5, seconds)


async def interruptible_wait(seconds):
    deadline = time.monotonic() + seconds
    while (remaining := deadline - time.monotonic()) > 0:
        await ctx.boundary()
        await asyncio.sleep(min(remaining, 0.5))


class RequestGuard:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.last_started = None
        self.terminal_error = None
        self.last_response_id = None

    async def before_request(self):
        await ctx.boundary()
        interval = max(5.0, float(config.CRAWLER_MAX_SLEEP_SEC))
        previous = None
        if ctx.active():
            async with ctx.ownership() as (db, _, shard):
                account = await db.get(m.CrawlerAccount, shard.account_id)
                if account.risk_state != "clear" and (
                    not account_risk.reviewing_request.get() or account.risk_state == "restricted"
                ):
                    raise PlatformAccessError("账号存在待处理风险，采集请求已停止")
                if account.cooldown_until and account.cooldown_until > utcnow():
                    raise AccountCoolingDown("账号仍在限频等待期")
                if account.slow_until and account.slow_until > utcnow():
                    interval = max(interval, 10.0)
                previous = account.last_request_at
        if previous:
            await interruptible_wait(max(0, interval - (utcnow() - previous).total_seconds()))
        if self.last_started is not None:
            await interruptible_wait(max(0, interval - (time.monotonic() - self.last_started)))
        if ctx.active():
            async with ctx.ownership() as (db, _, shard):
                account = await db.get(m.CrawlerAccount, shard.account_id)
                account.last_request_at = utcnow()
        self.last_started = time.monotonic()

    async def succeeded(self):
        # Risk review and original-request confirmation own the restriction lifecycle.
        return

    async def record(self, state, reason, *, retain_session=False, until=None, status=None, evidence=None):
        if not ctx.active():
            return None
        async with ctx.ownership() as (_, task, shard):
            task_id, shard_id, account_id = task.task_id, shard.shard_id, shard.account_id
        return await account_risk.record(get_task_repository(), account_id, state, reason,
            task_id=task_id, shard_id=shard_id, evidence={"http_status": status,
                "raw_response_id": self.last_response_id if isinstance(self.last_response_id, str) else None,
                **(evidence or {})},
            restriction_until=until, retain_session=retain_session)

    async def limited(self, retry_after=None):
        if not ctx.active():
            raise RateLimitError("平台返回 HTTP 429", status_code=429)
        until = utcnow() + timedelta(seconds=retry_seconds(retry_after))
        if ctx.active():
            async with ctx.ownership() as (db, _, shard):
                account = await db.get(m.CrawlerAccount, shard.account_id)
                account.cooldown_until = until
                account.rate_limit_attempts += 1
            await self.record("rate_limited", "平台返回 HTTP 429，已暂停，等待期结束后请人工确认", until=until, status=429,
                              evidence={"retry_after": str(retry_after or "")[:200]})
        raise AccountCoolingDown("平台请求限频，已保存等待期限并暂停")

    async def send(self, owner, platform, method, url, *, client_factory=None, **kwargs):
        from tools.httpx_util import make_async_client
        client_factory = client_factory or make_async_client
        safe_read = method.upper() in ("GET", "HEAD") or (
            platform == "xhs" and method.upper() == "POST" and
            url.split("?", 1)[0].endswith(("/search/notes", "/feed")))
        for attempt in range(3 if safe_read else 1):
            await self.before_request()
            try:
                async with client_factory(proxy=owner.proxy, trust_env=False) as client:
                    response = await client.request(method, url, timeout=owner.timeout, **kwargs)
                self.last_response_id = await raw_archive.capture_http(platform, method, url, response)
                await sync_response_cookies(owner, response, url)
            except (httpx.ConnectError, httpx.ConnectTimeout, httpx.ReadTimeout) as exc:
                if not safe_read or attempt == 2:
                    raise exc
            else:
                if response.status_code not in (502, 503, 504) or not safe_read or attempt == 2:
                    return response
            await interruptible_wait((5, 15)[attempt])

    async def classify(self, response):
        code = response.status_code
        if code == 429:
            await self.limited(response.headers.get("retry-after"))
        error_type = {401: AuthenticationError, 403: PlatformAccessError,
                      461: VerificationRequiredError, 471: VerificationRequiredError}.get(code)
        if error_type:
            raise error_type(f"平台请求返回 HTTP {code}", status_code=code)
        try:
            payload = response.json()
        except ValueError:
            payload = {}
        if isinstance(payload, dict):
            message = str(payload.get("msg") or payload.get("message") or payload.get("status_msg") or "")
            if any(word in message for word in ("验证码", "安全验证", "captcha")) or payload.get("verify_ticket"):
                raise VerificationRequiredError("平台要求人工验证")
            if any(word in message for word in ("账号封禁", "帐号封禁", "账号被限制", "账号异常")):
                await self.record("restricted", "平台提示账号限制，请核对账号通知")
                raise PlatformAccessError("平台提示账号限制")
            if any(word in message for word in ("请先登录", "登录失效", "登陆失效")):
                raise AuthenticationError("平台登录已失效")
        text = response.text[:10000].lower()
        if "<html" in text and any(word in text for word in ("captcha", "安全验证", "verifycenter")):
            raise VerificationRequiredError("平台返回人工验证页面")

    async def run(self, operation, client):
        async with self.lock:
            if self.terminal_error:
                raise self.terminal_error
            try:
                try:
                    return await operation()
                except VerificationRequiredError:
                    if not ctx.active():
                        raise
                    event_id = await self.record("verification", "平台要求人工安全验证，采集请求已暂停", retain_session=True)
                    return await human_review(client, operation, event_id)
                except AuthenticationError:
                    await self.record("login_expired", "平台登录已失效，请重新登录并确认风险处理结果")
                    raise
                except PlatformAccessError:
                    if ctx.active():
                        await ctx.boundary()
                        await self.record("access_check", "平台访问受限，请检查原始响应与账号通知")
                    raise
            except BaseException as exc:
                self.terminal_error = exc
                raise


async def human_review(client, operation, event_id, *, target_url=None, message=None):
    from api.services.browser_verification import BrowserVerification
    async with ctx.ownership() as (_, _, shard):
        account_id = shard.account_id
    pending = await ctx.progress("verification")
    if ((pending.get("account_id") and pending["account_id"] != account_id) or
            (pending.get("risk_event_id") and pending["risk_event_id"] != event_id)):
        # The prior event remains in the account audit table and task event history.
        pending = {}
    await ctx.checkpoint("verification", **{**pending, "account_id": account_id, "risk_event_id": event_id})

    async def check():
        token = account_risk.reviewing_request.set(True)
        try:
            await client.update_cookies(client.playwright_page.context)
            result = await operation()
            if result is False or result is None:
                return False
            await account_risk.resolve(get_task_repository(), account_id,
                                       "人工操作后的原请求已返回有效业务响应", event_id=event_id)
            return result
        finally:
            account_risk.reviewing_request.reset(token)

    return await BrowserVerification(client.playwright_page, check).run(target_url, message)


async def verification_succeeded():
    if ctx.active():
        async with ctx.ownership() as (db, _, shard):
            account = await db.get(m.CrawlerAccount, shard.account_id)
            account.slow_until = utcnow() + timedelta(minutes=10)


async def sync_response_cookies(client, response, url):
    """Apply server cookie updates to the same browser, constrained to the response host."""
    from urllib.parse import urlsplit
    from playwright.async_api import Page
    page = getattr(client, "playwright_page", None)
    if not isinstance(page, Page) or not response.cookies:
        return
    hostname = urlsplit(url).hostname or ""
    cookies = []
    for cookie in response.cookies.jar:
        domain = cookie.domain.lstrip(".")
        if hostname != domain and not hostname.endswith("." + domain):
            continue
        value = dict(name=cookie.name, value=cookie.value, domain=cookie.domain,
                     path=cookie.path or "/", secure=cookie.secure,
                     httpOnly=cookie.has_nonstandard_attr("HttpOnly"))
        if cookie.expires is not None:
            value["expires"] = cookie.expires
        same_site = cookie.get_nonstandard_attr("SameSite")
        if same_site and same_site.capitalize() in ("Strict", "Lax", "None"):
            value["sameSite"] = same_site.capitalize()
        cookies.append(value)
    if cookies:
        await page.context.add_cookies(cookies)
        await client.update_cookies(page.context)
        if ctx.active():
            from api.services.task_store import report
            async with ctx.ownership() as (db, task, shard):
                report(db, task, "账号会话已同步浏览器与请求客户端", "session_sync",
                       shard=shard.shard_id, details={"account_id": shard.account_id,
                           "updated_at": utcnow().isoformat(), "domain": hostname})
