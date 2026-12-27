"""Run exactly one fenced shard in its own interpreter and browser profile."""

import asyncio
import logging
import re
import sys
from contextlib import nullcontext
from pathlib import Path

from playwright.async_api import Error as PlaywrightError
from sqlalchemy import select
from database.models import XhsNote

from database import task_mapping as ctx
from api.services.task_profile import ProfileBusy, locked_profile
from api.services.task_errors import INTERFACES, current_operation, is_public_diagnostic
from api.services.secrets import decrypt_secret
from api.services.task_store import get_task_repository
from database import task_models as m
from database.raw_archive import RawArchiveError
from database.raw_archive import collection_context
from tools.platform_errors import PlatformTransportError, browser_transport_message
from douyin_pc.protocol import PCError
from api.services.douyin_pc import managed as use_pc


async def main():
    # Upstream adapters sometimes log complete platform responses, cookie dictionaries or signed URLs.
    # The WebUI consumes structured state/checkpoint events instead.
    logging.disable(logging.CRITICAL)
    import config
    from main import CrawlerFactory, _flush_excel_if_needed
    from cmd_arg.arg import _normalize_tieba_note_id, _normalize_tieba_creator_url
    import json

    async with ctx.ownership() as (db, task, shard):
        account = await db.get(m.CrawlerAccount, shard.account_id)
        collection_context.set(dict(task_id=task.task_id, shard_id=shard.shard_id,
                                    account_id=shard.account_id, run_number=task.run_number))
        config.PLATFORM, config.CRAWLER_TYPE, config.KEYWORDS = (
            task.platform,
            task.crawler_type,
            shard.target,
        )
        local_pc = use_pc(task.platform)
        if local_pc:
            if task.proxy_pool_id or account.login_type != 'qrcode':
                raise PCError('conflict')
            config.LOGIN_TYPE, config.COOKIES = 'qrcode', ''
        else:
            config.LOGIN_TYPE, config.COOKIES = account.login_type, decrypt_secret(account.encrypted_cookies)
            config.USER_DATA_DIR = str(Path(account.profile_path).parent.parent / "%s" / account.account_id)
            Path(account.profile_path).mkdir(parents=True, exist_ok=True, mode=0o700)
        config.SAVE_LOGIN_STATE = True
        config.ENABLE_IP_PROXY = False
        config.SAVE_DATA_OPTION = (
            ("sqlite" if get_task_repository().sqlite else "db")
            if task.platform in ctx.TABLES
            else task.save_option
        )
        config.SAVE_DATA_PATH = str(Path("data") / "tasks" / task.task_id / shard.shard_id)
        config.CRAWLER_MAX_NOTES_COUNT = (
            task.total_quota if task.total_quota is not None else float("inf")
        )
        settings, filters = json.loads(task.storage_json), json.loads(task.filters_json)
        config.CRAWLER_MAX_COMMENTS_COUNT_SINGLENOTES = settings.get("comment_per_post") or task.total_comment_quota or 10
        config.HEADLESS, config.ENABLE_GET_MEDIA = False if task.platform in ("xhs", "dy", "wb") else settings["headless"], settings["enable_media"]
        config.ENABLE_GET_COMMENTS, config.ENABLE_GET_SUB_COMMENTS = (
            settings["enable_comments"],
            settings["enable_sub_comments"],
        )
        config.CRAWLER_MAX_SLEEP_SEC = settings["request_interval"]
        if task.platform in ("xhs", "dy", "wb"):
            config.MAX_CONCURRENCY_NUM = 1
            # The durable guard paces every managed request from the previous start.
            # Do not add another per-page/per-comment sleep after the response.
            config.CRAWLER_MAX_SLEEP_SEC = 0
        config.ENABLE_CDP_MODE = False
        config.START_PAGE = shard.current_page
        config.ROTATION_FIRST_PAGE_ONLY = any(shard.target in pair for pair in settings.get('rotation_pairs', []))
        config.SORT_TYPE = filters.get("sort", "general") if task.platform == "xhs" else config.SORT_TYPE
        config.XHS_NOTE_TYPE = filters.get("content_type", 0)
        if task.platform == "xhs":
            from media_platform.xhs.search_filters import native_time_filter, time_bounds

            config.XHS_SEARCH_TIME = native_time_filter(filters, task.started_at)
            config.XHS_TIME_BOUNDS = time_bounds(filters, task.started_at)
            config.XHS_SEARCH_START_PAGE = settings["start_page"]
            config.XHS_FIRST_PAGE_ONLY = config.ROTATION_FIRST_PAGE_ONLY
        config.DY_SORT, config.DY_CHANNEL = (
            filters.get("sort", 0),
            filters.get("search_channel", "aweme_general"),
        )
        config.PUBLISH_TIME_TYPE = int(filters.get("time_range", 0))
        config.TIEBA_SORT, config.WEIBO_SEARCH_TYPE = (
            str(filters.get("sort", "1")),
            filters.get("search_channel", "default"),
        )
        lists = {
            "xhs": ("XHS_SPECIFIED_NOTE_URL_LIST", "XHS_CREATOR_ID_LIST"),
            "dy": ("DY_SPECIFIED_ID_LIST", "DY_CREATOR_ID_LIST"),
            "tieba": ("TIEBA_SPECIFIED_ID_LIST", "TIEBA_CREATOR_URL_LIST"),
            "wb": ("WEIBO_SPECIFIED_ID_LIST", "WEIBO_CREATOR_ID_LIST"),
            "ks": ("KS_SPECIFIED_ID_LIST", "KS_CREATOR_ID_LIST"),
            "bili": ("BILI_SPECIFIED_ID_LIST", "BILI_CREATOR_ID_LIST"),
            "zhihu": ("ZHIHU_SPECIFIED_ID_LIST", "ZHIHU_CREATOR_URL_LIST"),
        }
        target = shard.target
        switch_marker = await db.scalar(select(m.CrawlerCheckpoint).where(
            m.CrawlerCheckpoint.shard_id == shard.shard_id,
            m.CrawlerCheckpoint.boundary == "account_switch",
        ))
        config.XHS_REFRESH_TARGET_SESSION = bool(switch_marker and json.loads(switch_marker.payload_json).get("refresh_target_session"))
        if task.platform == "xhs" and config.XHS_REFRESH_TARGET_SESSION and task.crawler_type in ("detail", "creator"):
            from urllib.parse import urlsplit, urlunsplit
            parsed = urlsplit(target)
            if parsed.scheme:
                target = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, "", ""))
        if task.platform == "xhs" and not config.XHS_REFRESH_TARGET_SESSION and task.crawler_type == "detail" and re.fullmatch(r"[0-9a-f]{24}", target):
            # Re-open an existing note using its own saved share link. The task UI only needs the ID.
            stored_url = await db.scalar(select(XhsNote.note_url).where(XhsNote.note_id == target))
            target = stored_url or target
        if task.crawler_type in ("detail", "creator"):
            if task.platform == "tieba":
                target = (
                    _normalize_tieba_note_id
                    if task.crawler_type == "detail"
                    else _normalize_tieba_creator_url
                )(target)
            setattr(config, lists[task.platform][int(task.crawler_type == "creator")], [target])
    if task.proxy_pool_id:
        from .proxy_service import acquire

        config.STATIC_PROXY_URL = await acquire(
            get_task_repository(), shard.lease_token, task.proxy_pool_id
        )
        config.ENABLE_IP_PROXY, config.IP_PROXY_PROVIDER_NAME = True, "static"
    config.XHS_MANUAL_VERIFICATION = task.platform == "xhs" and (await ctx.progress("verification")).get("requested", False)
    config.XHS_FORCE_QR_LOGIN = not config.XHS_MANUAL_VERIFICATION and task.platform == "xhs" and account.login_type == "qrcode" and (
        (task.purpose == "login" and settings.get("force_qr", True))
        or (await ctx.progress("reauth")).get("requested", False)
    )
    crawler = CrawlerFactory.create_crawler(config.PLATFORM)
    with nullcontext() if local_pc else locked_profile(account.profile_path):
        try:
            if not (await ctx.progress("target")).get("done"):
                if local_pc:
                    from .douyin_bridge import run_shard
                    await run_shard(crawler, task, shard, account)
                else:
                    await crawler.start()
            if task.purpose == "crawl":
                await ctx.checkpoint("target", done=True)
            if (
                task.platform in ctx.TABLES
                and task.purpose == "crawl"
                and task.save_option not in ("db", "sqlite")
            ):
                from .task_results import materialize

                await materialize(get_task_repository(), task, shard, Path(config.SAVE_DATA_PATH))
            else:
                _flush_excel_if_needed()
        finally:
            if browser := getattr(crawler, "browser_context", None):
                try:
                    await browser.close()
                except Exception:
                    pass


async def run_with_diagnostics():
    try:
        await main()
    except BaseException as exc:
        # Read the asyncio context here, before run() restores the caller's context.
        transformed = False
        if isinstance(exc, PlaywrightError):
            import config

            message, category = browser_transport_message(config.PLATFORM, exc)
            exc = PlatformTransportError(message, platform=config.PLATFORM, category=category)
            transformed = True
        operation = current_operation.get()
        reason = getattr(exc, "public_reason", "")
        if not reason and type(exc).__name__ == "DataFetchError":
            reason = str(exc)
        print("TASK_CONTEXT", operation if operation in INTERFACES else "unknown",
              reason if is_public_diagnostic(reason) else "", flush=True)
        if transformed:
            raise exc from None
        raise


def run():
    try:
        asyncio.run(run_with_diagnostics())
        return 0
    except RawArchiveError as exc:
        print(str(exc), file=sys.stderr)
        return 43
    except ctx.BoundaryExit as exc:
        return {"awaiting_login": 21, "controlled": 23, "lost": 23, "proxy_expired": 22,
                "service_wait": 36, "budget": 37, "authorization": 38, "invalid_response": 39, "pagination_stalled": 40,
                "risk_wait": 41, "source_budget": 42, "media_disk": 45, "media_storage": 46, "account_budget": 48,
                "media_fetch": 47}.get(exc.outcome, 1)
    except ProfileBusy:
        return 24
    except PCError as exc:
        return {'proxy': 50, 'browser': 51}.get(exc.code, 49)
    except SystemExit:
        # Several legacy login routines exit(0) on QR timeout.
        return 21
    except BaseException as exc:
        from httpx import ProxyError, RequestError
        from tenacity import RetryError

        if isinstance(exc, RetryError) and exc.last_attempt.failed:
            exc = exc.last_attempt.exception()
        if isinstance(exc, ctx.BoundaryExit):
            return 21 if exc.outcome == "awaiting_login" else 23
        if "ProcessSingleton" in str(exc) or "SingletonLock" in str(exc):
            return 24
        if isinstance(exc, ProxyError) or any(
            s in str(exc)
            for s in (
                "ERR_PROXY_CONNECTION_FAILED",
                "ERR_TUNNEL_CONNECTION_FAILED",
                "ERR_NO_SUPPORTED_PROXIES",
            )
        ):
            return 22
        if type(exc).__name__ == "LoginError":
            if "300012" in str(exc):
                return 25
            if "within" in str(exc):
                return 26
            if "could not be loaded" in str(exc) or "二维码未加载" in str(exc):
                return 27
        if type(exc).__name__ == "AuthenticationError":
            return 21
        if type(exc).__name__ == "SessionTargetUnavailable":
            return 35
        if type(exc).__name__ == "DataFetchError":
            return 39
        if type(exc).__name__ == "VerificationRequiredError":
            return 30 if exc.status_code == 471 else 29
        if type(exc).__name__ == "RateLimitError":
            return 31
        if type(exc).__name__ == "VerificationClosed":
            return 32
        if type(exc).__name__ == "AccountCoolingDown":
            return 33
        if type(exc).__name__ == "AccountRateLimitExhausted":
            return 34
        if type(exc).__name__ in ("IPBlockError", "PlatformAccessError"):
            return 28
        if isinstance(exc, RequestError):
            return 44
        if type(exc).__name__ == "LoginError":
            return 21
        # Only a class and source location leave the child. Platform payloads stay private.
        import traceback

        trace = traceback.extract_tb(exc.__traceback__)
        frame = trace[-1] if trace else None
        print(
            "TASK_ERROR",
            type(exc).__name__,
            Path(frame.filename).name if frame else "unknown",
            frame.lineno if frame else 0,
            flush=True,
        )
        return 1


if __name__ == "__main__":
    sys.exit(run())
