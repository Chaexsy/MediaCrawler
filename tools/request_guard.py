"""Account-serialized reads and durable, manually reviewed platform restrictions."""
import asyncio
import json
import math
import time
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import parse_qs, urlsplit

import httpx
from playwright.async_api import Error as PlaywrightError
from sqlalchemy import select, update
import config
from database import task_mapping as ctx, task_models as m, raw_archive, lead_state
from api.services.task_store import effective_interval, get_task_repository, report, utcnow
from api.services.task_errors import current_operation
from api.services import account_risk, source_control
from tools.platform_errors import (
    AuthenticationError,
    PlatformAccessError,
    PlatformTransportError,
    RateLimitError,
    VerificationRequiredError,
    browser_transport_message,
)

manual_confirmation = ContextVar("manual_confirmation", default=False)


def request_purpose(platform, url):
    endpoint = urlsplit(url)
    path = endpoint.path.rstrip("/")
    if path.endswith(("/selfinfo", "/api/config")):
        return "login"
    if "/comment" in path:
        return "sub_comments" if path.endswith("/reply") or "/sub/" in path else "comments"
    if platform == "wb" and path == "/api/container/getIndex":
        query = parse_qs(endpoint.query, keep_blank_values=True)
        return "creator" if "value" in query or "since_id" in query else "search"
    if "/search/" in path:
        return "search"
    if path.endswith(("/user_posted", "/aweme/post")) or path.startswith("/u/") or "/user/profile/" in path:
        return "creator"
    return "detail"


class AccountCoolingDown(PlatformAccessError):
    pass


class AccountRateLimitExhausted(PlatformAccessError):
    pass


def retry_seconds(value, attempt=0):
    """Return a safe lower bound. A malformed explicit deadline requires review."""
    if value is None or value == "":
        return (60, 180, 600)[min(attempt, 2)]
    try:
        text = str(value).strip()
        if text.isascii() and text.isdecimal():
            seconds = int(text)
        else:
            deadline = parsedate_to_datetime(text)
            seconds = math.ceil((deadline - datetime.now(timezone.utc)).total_seconds())
        if seconds >= (datetime.max - utcnow()).total_seconds() - 1:
            return None
        return max(5, seconds)
    except (TypeError, ValueError, OverflowError):
        return None


def request_timestamp():
    """Round up so second-precision MySQL timestamps cannot shorten a minimum wait."""
    now = utcnow()
    if now.microsecond and not get_task_repository().sqlite:
        return now.replace(microsecond=0) + timedelta(seconds=1)
    return now


async def interruptible_wait(seconds):
    deadline = time.monotonic() + seconds
    while (remaining := deadline - time.monotonic()) > 0:
        await ctx.boundary()
        await asyncio.sleep(min(remaining, 0.5))


def confirmed_response(result):
    """Only accept a verified login or an identifiable, successful business result."""
    if result is True:
        return True
    if not isinstance(result, dict) or not result:
        return False
    if result.get("success", True) is not True or result.get("ok", 1) != 1:
        return False
    if any(str(result.get(key, 0)) != "0" for key in ("code", "status_code")):
        return False
    if "login" in result:
        return result["login"] is True
    if isinstance(result.get("data"), dict):
        login = result["data"].get("result")
        return isinstance(login, dict) and login.get("success") is True
    if any(isinstance(result.get(key), list) for key in ("items", "data", "cards", "notes", "comments", "aweme_list")):
        return True
    if result.get("_matched_note") is True:
        return True
    return any(isinstance(result.get(key), dict) and result[key]
               for key in ("mblog", "aweme_detail", "userInfo", "user"))


class RequestGuard:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.last_started = None
        self.terminal_error = None
        self.last_response_id = None
        self.usage = None
        self.grant = None

    async def _admit(self, db, task, shard, platform, purpose):
        now = utcnow()
        if ((platform and platform != task.platform) or shard.account_id not in json.loads(task.account_ids_json)
                or (task.authorization_until and task.authorization_until <= now)):
            raise ctx.BoundaryExit("authorization")
        if task.purpose != "crawl" and purpose not in ("login", "navigation", "verification"):
            raise ctx.BoundaryExit("authorization")
        settings = json.loads(task.storage_json)
        if purpose in ("media", "comments", "sub_comments") and (
            task.purpose != "crawl" or not settings.get("enable_" + purpose)
        ):
            raise ctx.BoundaryExit("authorization")
        account = await db.get(m.CrawlerAccount, shard.account_id)
        if not account or account.platform != task.platform:
            raise ctx.BoundaryExit("authorization")
        review = account_risk.reviewing_request.get()
        event = None
        pending = json.loads(task.risk_event_ids_json)
        if review:
            event = await db.get(m.CrawlerRiskEvent, review)
            if (account.risk_state != "verification" or pending != [review] or not event
                    or event.resolved_at or event.shard_id != shard.shard_id or event.account_id != shard.account_id):
                raise PlatformAccessError("原验证事件已变化，暂停访问")
        elif pending and account.risk_state == "clear":
            raise ctx.BoundaryExit("risk_wait")
        elif account.risk_state != "clear":
            raise PlatformAccessError("账号存在待处理风险，采集请求已停止")
        if any(end and end > now for end in (account.cooldown_until, account.restriction_until)):
            raise AccountCoolingDown("账号仍在限制等待期")
        wait = await db.get(m.CrawlerServiceWait, task.platform)
        if wait and wait.retry_at > now:
            raise ctx.BoundaryExit("service_wait")
        if task.request_budget is not None and task.requests_used >= task.request_budget:
            raise ctx.BoundaryExit("budget")
        source = await db.get(m.CrawlerSource, account.source_id) if account.source_id else None
        operation = "login" if purpose in ("navigation", "verification") else purpose
        if operation == "business":
            operation = task.crawler_type
        if source_control.account_block(account, source, task.platform, {operation}, now,
                                        purpose=task.purpose, check_budget=False):
            raise ctx.BoundaryExit("authorization")
        if source_control.exhausted(account, now):
            raise ctx.BoundaryExit("account_budget")
        if task.platform == "tieba" and source is None and account.operations_json is None:
            # Historical Tieba jobs predate the account usage ledger.
            return account, None, now, event
        if not source:
            raise ctx.BoundaryExit("authorization")
        if source_control.exhausted(source, now):
            raise ctx.BoundaryExit("source_budget")
        if purpose == "metadata" and (not settings.get('enable_metadata', True) or
                                      source.metadata_misses >= source_control.METADATA_MISS_LIMIT):
            raise ctx.BoundaryExit("authorization")
        if await db.scalar(select(m.CrawlerAccount.account_id).where(
                m.CrawlerAccount.source_id == source.source_id,
                m.CrawlerAccount.account_id != account.account_id,
                m.CrawlerAccount.risk_state != "clear").limit(1)):
            raise ctx.BoundaryExit("risk_wait")
        return account, source, now, event

    async def before_request(self, platform=None, purpose="business"):
        current_operation.set(purpose)
        interval = max(5.0, float(config.CRAWLER_MAX_SLEEP_SEC))
        if not ctx.active() and self.last_started is not None:
            await interruptible_wait(interval - (time.monotonic() - self.last_started))
        waited_for = None
        while ctx.active():
            async with ctx.ownership() as (db, task, shard):
                account, source, now, event = await self._admit(db, task, shard, platform, purpose)
                if source is None:
                    return
                interval = effective_interval(json.loads(task.storage_json))
                if account.slow_until and account.slow_until > utcnow():
                    interval = max(interval, 10.0)
                previous = max(filter(None, (account.last_request_at, source.last_request_at)), default=None)
                remaining = interval - (utcnow() - previous).total_seconds() if previous else 0
                if remaining <= 0 or (previous, interval) == waited_for:
                    # The queue transaction also serializes the final budget slot across Workers.
                    category = task.crawler_type if purpose == "business" else purpose
                    if lead_state.refreshing.get() and purpose == "detail":
                        if task.refresh_used >= json.loads(task.storage_json).get("refresh_budget", 0):
                            raise lead_state.RefreshExhausted()
                        task.refresh_used += 1
                        category = "refresh"
                    account.last_request_at = source.last_request_at = utcnow()
                    task.requests_used += 1
                    for policy in (account, source):
                        policy.used = source_control.used_today(policy, now) + 1
                        policy.budget_day = source_control.billing_day(now)
                    self.grant = (shard.lease_token, source.source_id, source.version)
                    self.usage = source_control.usage_key(task, shard, source, category, now)
                    review = purpose != "verification" and bool(manual_confirmation.get() or event)
                    if review and event:
                        event.review_count += 1
                        event.last_review_at = now
                    await source_control.increment(db, self.usage, attempts=1, reviews=int(review))
                    break
            await interruptible_wait(remaining)
            waited_for = (previous, interval)
        self.last_started = time.monotonic()

    async def succeeded(self):
        if self.usage and self.usage["purpose"] in ("search", "creator", "comments", "sub_comments", "detail", "refresh"):
            async with get_task_repository().sessions.begin() as db:
                await db.execute(update(m.CrawlerAccount).where(
                    m.CrawlerAccount.account_id == self.usage["account_id"]).values(last_business_at=utcnow()))

    async def received(self):
        if self.usage:
            # Receipt accounting touches only the row reserved on admission, outside the queue lock.
            usage = m.CrawlerRequestUsage
            async with get_task_repository().sessions.begin() as db:
                await db.execute(update(usage).filter_by(**self.usage).values(responses=usage.responses + 1))

    async def record(self, state, reason, *, retain_session=False, until=None, status=None, evidence=None):
        if not ctx.active():
            return None
        async with ctx.ownership(recording_response=True) as (_, task, shard):
            task_id, shard_id, account_id = task.task_id, shard.shard_id, shard.account_id
        return await account_risk.record(get_task_repository(), account_id, state, reason,
            task_id=task_id, shard_id=shard_id, evidence={"http_status": status,
                "raw_response_id": self.last_response_id if isinstance(self.last_response_id, str) else None,
                **(evidence or {})},
            restriction_until=until, retain_session=retain_session)

    async def limited(self, retry_after=None):
        if not ctx.active():
            raise RateLimitError("平台返回 HTTP 429", status_code=429)
        seconds = retry_seconds(retry_after)
        until = request_timestamp() + timedelta(seconds=seconds) if seconds else None
        message = "平台返回 HTTP 429，已暂停，等待期结束后请人工确认" if until else "无法解析限频期限，请人工核对平台通知"
        await self.record("rate_limited", message, until=until, status=429,
                          evidence={"retry_after": str(retry_after or "")[:200]})
        raise AccountCoolingDown("平台请求限频，已保存等待期限并暂停")

    async def service_wait(self, status, headers):
        value = headers.get("retry-after")
        if status not in (502, 503, 504) or value is None:
            return
        if not ctx.active():
            raise httpx.RequestError("平台服务暂不可用，请遵守 Retry-After")
        seconds = retry_seconds(value)
        if not seconds:
            await self.record("access_check", "服务等待期限无法解析，请核对响应后再继续", status=status)
            raise ctx.BoundaryExit("controlled")
        async with ctx.ownership(recording_response=True) as (db, task, shard):
            until = request_timestamp() + timedelta(seconds=seconds)
            wait = await db.get(m.CrawlerServiceWait, task.platform)
            if wait:
                wait.retry_at = max(wait.retry_at, until)
            else:
                wait = m.CrawlerServiceWait(platform=task.platform, retry_at=until)
                db.add(wait)
            report(db, task, f"HTTP {status}，平台服务等待至 {wait.retry_at.isoformat()} UTC",
                   "service_wait", "warning", shard.shard_id)
        raise ctx.BoundaryExit("service_wait")

    async def check_auxiliary_status(self, status, headers):
        """Navigation and media have no business payload suitable for automatic confirmation."""
        await self.received()
        await self.service_wait(status, headers)
        if status == 429:
            await self.limited(headers.get("retry-after"))
        state = {401: "login_expired", 403: "access_check", 461: "verification", 471: "verification"}.get(status)
        if state:
            event_id = await self.record(state, f"平台返回 HTTP {status}，已暂停，请核对账号通知", status=status)
            if state == "verification" and event_id:
                from api.services.verification_notice import notify_verification
                await notify_verification(event_id)
            raise ctx.BoundaryExit("controlled")

    async def archive_response(self, capture, status, headers):
        self.last_response_id = None
        received_us = time.time_ns() // 1000
        try:
            self.last_response_id = await capture
        except raw_archive.RawArchiveError as exc:
            # A storage failure is fatal, but it must not erase a received restriction.
            if ctx.active():
                try:
                    await self.check_auxiliary_status(status, headers)
                except (ctx.BoundaryExit, AccountCoolingDown):
                    raise exc from None
            raise
        if self.grant and self.usage["purpose"] in ("search", "creator", "detail", "refresh"):
            rid = self.last_response_id if isinstance(self.last_response_id, str) else None
            lead_state.latest.set(lead_state.Observation(*self.grant, received_us, rid))
        await self.received()
        await self.service_wait(status, headers)
        if status == 429:
            await self.limited(headers.get("retry-after"))

    async def send(self, owner, platform, method, url, *, client_factory=None, **kwargs):
        from tools.httpx_util import make_async_client
        client_factory = client_factory or make_async_client
        safe_read = method.upper() in ("GET", "HEAD") or (
            platform == "xhs" and method.upper() == "POST" and
            url.split("?", 1)[0].endswith(("/search/notes", "/feed")))
        reviewing = manual_confirmation.get() or account_risk.reviewing_request.get()
        attempts = 3 if safe_read and not reviewing else 1
        purpose = request_purpose(platform, url)
        for attempt in range(attempts):
            await self.before_request(platform, purpose)
            try:
                if platform == 'dy' and vars(owner).get('pc'):
                    response = await owner.pc.read(method, url, kwargs.get('params', {}))
                else:
                    async with client_factory(proxy=owner.proxy, trust_env=False) as client:
                        response = await client.request(method, url, timeout=owner.timeout, **kwargs)
            except (httpx.ConnectError, httpx.ConnectTimeout, httpx.ReadTimeout):
                if attempt == attempts - 1:
                    raise
            else:
                await self.archive_response(raw_archive.capture_http(platform, method, url, response),
                                            response.status_code, response.headers)
                if response.status_code < 400:
                    await sync_response_cookies(owner, response, url)
                if response.status_code not in (502, 503, 504) or attempt == attempts - 1:
                    return response
            await interruptible_wait((5, 15)[attempt])

    async def classify(self, response, *, allow_redirect=False):
        code = response.status_code
        if code == 429:
            await self.limited(response.headers.get("retry-after"))
        error_type = {401: AuthenticationError, 403: PlatformAccessError,
                      461: VerificationRequiredError, 471: VerificationRequiredError}.get(code)
        if error_type:
            raise error_type(f"平台请求返回 HTTP {code}", status_code=code)
        if 300 <= code < 400 and not allow_redirect:
            raise PlatformAccessError("平台返回未预期的重定向", status_code=code)
        if code >= 400:
            raise httpx.RequestError(f"平台请求返回 HTTP {code}")
        try:
            payload = response.json()
        except ValueError:
            payload = {}
        if isinstance(payload, dict):
            message = str(payload.get("msg") or payload.get("message") or payload.get("status_msg") or "")
            if any(word in message for word in ("账号封禁", "帐号封禁", "账号被限制", "账号异常")):
                await self.record("restricted", "平台提示账号限制，请核对账号通知")
                raise PlatformAccessError("平台提示账号限制")
            if any(word in message for word in ("验证码", "安全验证", "captcha")) or payload.get("verify_ticket"):
                raise VerificationRequiredError("平台要求人工验证")
            if any(word in message for word in ("请求过于频繁", "请求频率过高", "访问过于频繁")):
                await self.limited(response.headers.get("retry-after"))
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
                    result = await operation()
                    await self.succeeded()
                    return result
                except VerificationRequiredError:
                    if not ctx.active():
                        raise
                    event_id = await self.record("verification", "平台要求人工安全验证，采集请求已暂停", retain_session=True)
                    return await human_review(client, operation, event_id)
                except AuthenticationError:
                    await self.record("login_expired", "平台登录已失效，请重新登录并确认风险处理结果")
                    raise
                except AccountCoolingDown:
                    raise
                except PlatformAccessError:
                    if ctx.active():
                        await ctx.boundary()
                        await self.record("access_check", "平台访问受限，请检查原始响应与账号通知")
                    raise
            except lead_state.RefreshExhausted:
                raise
            except BaseException as exc:
                self.terminal_error = exc
                raise


async def guarded_navigation(page, url, platform, **kwargs):
    guard = RequestGuard()
    active = ctx.active()
    attempts = 3 if active else 1
    waits = (5, 15)
    for attempt in range(attempts):
        if active:
            await guard.before_request(platform, "navigation")
        try:
            response = await page.goto(url, **kwargs)
        except PlaywrightError as exc:
            if attempt + 1 < attempts and any(
                marker in str(exc).lower()
                for marker in (
                    "err_connection_reset",
                    "connection reset",
                    "recv failure",
                    "err_connection_timed_out",
                    "err_timed_out",
                    "err_name_not_resolved",
                    "err_network_changed",
                    "err_internet_disconnected",
                )
            ):
                await interruptible_wait(waits[attempt])
                continue
            message, category = browser_transport_message(platform, exc)
            raise PlatformTransportError(message, platform=platform, category=category) from exc
        if response and isinstance(response.status, int):
            await guard.check_auxiliary_status(response.status, response.headers)
        return response


async def human_review(client, operation, event_id, *, target_url=None, message=None):
    from api.services.browser_verification import BrowserVerification
    pc = vars(client).get('pc')
    async with ctx.ownership() as (_, _, shard):
        account_id = shard.account_id
    pending = await ctx.progress("verification")
    if ((pending.get("account_id") and pending["account_id"] != account_id) or
            (pending.get("risk_event_id") and pending["risk_event_id"] != event_id)):
        # The prior event remains in the account audit table and task event history.
        pending = {}
    await ctx.checkpoint("verification", **{**pending, "account_id": account_id, "risk_event_id": event_id})

    async def check():
        token = account_risk.reviewing_request.set(event_id)
        try:
            if not pc:
                await client.update_cookies(client.playwright_page.context)
            result = await operation()
            if not confirmed_response(result):
                raise ValueError("原请求未返回可确认的业务结果")
            await account_risk.resolve(get_task_repository(), account_id,
                                       "人工操作后的原请求已返回有效业务响应", event_id=event_id)
            return result
        finally:
            account_risk.reviewing_request.reset(token)

    panel = BrowserVerification(None, check, pc=pc) if pc else BrowserVerification(client.playwright_page, check)
    return await panel.run(target_url, message)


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
