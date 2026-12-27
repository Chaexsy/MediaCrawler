# -*- coding: utf-8 -*-
# Copyright (c) 2025 relakkes@gmail.com
#
# This file is part of MediaCrawler project.
# Repository: https://github.com/NanmiCoder/MediaCrawler/blob/main/media_platform/xhs/client.py
# GitHub: https://github.com/NanmiCoder
# Licensed under NON-COMMERCIAL LEARNING LICENSE 1.1
#

# 声明：本代码仅供学习和研究目的使用。使用者应遵守以下原则：
# 1. 不得用于任何商业用途。
# 2. 使用时应遵守目标平台的使用条款和robots.txt规则。
# 3. 不得进行大规模爬取或对平台造成运营干扰。
# 4. 应合理控制请求频率，避免给目标平台带来不必要的负担。
# 5. 不得用于任何非法或不当的用途。
#
# 详细许可条款请参阅项目根目录下的LICENSE文件。
# 使用本代码即表示您同意遵守上述原则和LICENSE中的所有条款。

import asyncio
import json
import re
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Union
from urllib.parse import quote, urlencode

import httpx
from playwright.async_api import BrowserContext, Error as PlaywrightError, Page
from tenacity import (
    RetryError,
    retry,
    retry_if_not_exception_type,
    stop_after_attempt,
    wait_fixed,
)
from tools.httpx_util import make_async_client

import config
from api.services.task_errors import XHS_SEARCH_PATH, empty_xhs_search_end
from database import raw_archive
from database import task_mapping as managed
from base.base_crawler import AbstractApiClient
from proxy.proxy_mixin import ProxyRefreshMixin
from tools import utils
from tools.request_guard import manual_confirmation

if TYPE_CHECKING:
    from proxy.proxy_ip_pool import ProxyIpPool

from .exception import (
    AuthenticationError,
    DataFetchError,
    IPBlockError,
    NoteNotFoundError,
    PlatformAccessError,
    RateLimitError,
    VerificationRequiredError,
)
from .field import SearchNoteType, SearchSortType
from .help import get_search_id
from .extractor import XiaoHongShuExtractor, extract_share_metadata
from .playwright_sign import sign_with_xhshow
from .request_guard import AccountCoolingDown, AccountRateLimitExhausted, RequestGuard


class XiaoHongShuClient(AbstractApiClient, ProxyRefreshMixin):

    @staticmethod
    def _check_access_status(status_code: int, headers=None) -> None:
        error_type = {
            401: AuthenticationError,
            403: PlatformAccessError,
            429: RateLimitError,
            461: VerificationRequiredError,
            471: VerificationRequiredError,
        }.get(status_code)
        if error_type:
            if error_type is VerificationRequiredError:
                raise error_type(f"XHS request blocked with HTTP {status_code}", status_code=status_code, headers=headers)
            # Exception messages exclude challenge identifiers and response bodies.
            raise error_type(f"XHS request blocked with HTTP {status_code}", status_code=status_code)

    def __init__(
        self,
        timeout=60,  # If media crawling is enabled, Xiaohongshu long videos need longer timeout
        proxy=None,
        *,
        headers: Dict[str, str],
        playwright_page: Page,
        cookie_dict: Dict[str, str],
        proxy_ip_pool: Optional["ProxyIpPool"] = None,
    ):
        self.proxy = proxy
        self.timeout = timeout
        self.headers = headers
        if config.XHS_INTERNATIONAL:
            self._host = "https://webapi.rednote.com"
            self._domain = "https://www.rednote.com"
        else:
            self._host = "https://edith.xiaohongshu.com"
            self._domain = "https://www.xiaohongshu.com"
        self.cookie_urls = [self._domain]
        self.IP_ERROR_STR = "Network connection error, please check network settings or restart"
        self.IP_ERROR_CODE = 300012
        self.SECURITY_LIMIT_CODE = 300011
        self.NOTE_NOT_FOUND_CODE = -510000
        self.NOTE_ABNORMAL_STR = "Note status abnormal, please check later"
        self.NOTE_ABNORMAL_CODE = -510001
        self.playwright_page = playwright_page
        self.cookie_dict = cookie_dict
        self._extractor = XiaoHongShuExtractor()
        self.request_guard = RequestGuard()
        self.verification_handler = None
        self.access_error = None
        # Initialize proxy pool (from ProxyRefreshMixin)
        self.init_proxy_pool(proxy_ip_pool)

    async def _pre_headers(self, url: str, params: Optional[Dict] = None, payload: Optional[Dict] = None) -> Dict:
        """请求头参数签名 (使用 xhshow 纯算法)

        Args:
            url: 请求 URI path
            params: GET 请求参数
            payload: POST 请求参数

        Returns:
            Dict: 签名后的请求头参数
        """
        if params is not None:
            data = params
            method = "GET"
        elif payload is not None:
            data = payload
            method = "POST"
        else:
            raise ValueError("params or payload is required")

        # 使用 xhshow 纯算法生成签名
        signs = sign_with_xhshow(
            uri=url,
            data=data,
            cookie_str=self.headers.get("Cookie", ""),
            method=method,
        )

        headers = {
            "X-S": signs["x-s"],
            "X-T": signs["x-t"],
            "x-S-Common": signs["x-s-common"],
            "X-B3-Traceid": signs["x-b3-traceid"],
        }
        self.headers.update(headers)
        return self.headers

    async def request(self, method, url, **kwargs) -> Union[str, Any]:
        async def original_request():
            return await self._request_once(method, url, **kwargs)

        return await self._recover_request(original_request, method, url, kwargs)

    async def _recover_request(self, operation, method, url, kwargs):
        # The same lock covers pacing, verification and the replayed request.
        async with self.request_guard.lock:
            if self.access_error:
                raise self.access_error
            try:
                try:
                    result = await operation()
                except VerificationRequiredError as challenge:
                    if not managed.active() or not self.verification_handler:
                        raise
                    result = await self.verification_handler(operation, method, url, kwargs, challenge=challenge)
            except (PlatformAccessError, IPBlockError, AccountCoolingDown, AccountRateLimitExhausted) as exc:
                # Stop queued calls before they can reopen a failed verification session.
                if managed.active():
                    self.access_error = exc
                    from api.services.browser_verification import VerificationClosed
                    if isinstance(exc, (VerificationClosed, AccountCoolingDown)):
                        raise
                    await managed.boundary()
                    state = "login_expired" if isinstance(exc, AuthenticationError) else "access_check"
                    await self.request_guard.record(state, "平台访问受限，请检查账号通知与原始响应", status=getattr(exc, "status_code", None))
                raise
            if "/selfinfo" not in url:
                await self.request_guard.succeeded()
            return result

    async def _request_once(self, method, url, **kwargs):
        await managed.boundary()
        """
        Wrapper for httpx common request method, processes request response
        Args:
            method: Request method
            url: Request URL
            **kwargs: Other request parameters, such as headers, body, etc.

        Returns:

        """
        # Check if proxy is expired before each request
        if self._proxy_ip_pool and self._proxy_ip_pool.is_current_proxy_expired():
            raise managed.BoundaryExit("proxy_expired")

        # return response.text
        return_response = kwargs.pop("return_response", False)
        signature = kwargs.pop("_signature", None)
        if signature:
            uri, params, payload = signature
            kwargs["headers"] = dict(await self._pre_headers(uri, params=params, payload=payload))
        elif "Cookie" in kwargs.get("headers", {}):
            kwargs["headers"] = {**kwargs["headers"], "Cookie": self.headers.get("Cookie", "")}
        response = await self.request_guard.send(self, "xhs", method, url, client_factory=make_async_client, **kwargs)
        self._check_access_status(response.status_code, response.headers)
        self.check_verification_html(response.text)
        if not 200 <= response.status_code < 300:
            if managed.active():
                await self.request_guard.classify(response)
            raise DataFetchError("小红书未返回有效业务响应")

        response_data: Optional[Dict] = None
        try:
            candidate_data = response.json()
            if isinstance(candidate_data, dict):
                response_data = candidate_data
        except (TypeError, ValueError):
            pass

        response_code = (
            str(response_data.get("code"))
            if response_data is not None and response_data.get("code") is not None
            else ""
        )
        if response_code == str(self.IP_ERROR_CODE):
            raise IPBlockError(self.IP_ERROR_STR)
        if response_code == str(self.SECURITY_LIMIT_CODE):
            raise PlatformAccessError(
                f"XHS account security restriction, code: {self.SECURITY_LIMIT_CODE}"
            )

        if response_data is not None:
            await self.request_guard.classify(response)
        if return_response:
            return response.text
        data = response_data
        if not isinstance(data, dict):
            raise DataFetchError("小红书响应缺少业务状态")
        if data.get("success") is True:
            result = data.get("data", True)
            if managed.active() and response_code not in ("", "0"):
                raise DataFetchError("小红书返回异常业务码")
            if managed.active() or manual_confirmation.get():
                path = url.split("?", 1)[0]
                if not isinstance(result, dict):
                    raise DataFetchError("原请求缺少业务数据")
                if path.endswith("/feed"):
                    items = result.get("items")
                    if not isinstance(items, list) or (items and not isinstance(items[0], dict)):
                        raise DataFetchError("小红书详情缺少结果列表")
                    if manual_confirmation.get() and not items:
                        raise DataFetchError("原请求未返回目标笔记")
                    expected = json.loads(kwargs.get("data") or "{}").get("source_note_id")
                    card = items[0].get("note_card") if items else None
                    if items and (not isinstance(card, dict) or not expected or card.get("note_id") != expected):
                        raise DataFetchError("原请求未返回目标笔记")
                elif path.endswith("/search/notes"):
                    # XHS can omit items entirely on the empty page after the last hit.
                    if not manual_confirmation.get() and empty_xhs_search_end(data):
                        result = {**result, "items": []}
                    if not isinstance(result.get("items"), list):
                        raise DataFetchError("小红书搜索响应缺少有效的笔记列表")
                elif "/comment/" in path and not isinstance(result.get("comments"), list):
                    raise DataFetchError("原请求未返回评论列表")
                elif path.endswith("/user_posted") and not isinstance(result.get("notes"), list):
                    raise DataFetchError("原请求未返回作者笔记列表")
            return result
        # IP_ERROR_CODE / SECURITY_LIMIT_CODE are already handled above, before return_response.
        elif data.get("code") in (self.NOTE_NOT_FOUND_CODE, self.NOTE_ABNORMAL_CODE):
            raise NoteNotFoundError(f"Note not found or abnormal, code: {data['code']}")
        else:
            err_msg = data.get("msg", None) or f"{response.text}"
            raise DataFetchError(err_msg)

    @staticmethod
    def check_verification_html(text):
        """Detect challenge shells without treating ordinary note text as a challenge."""
        start = text.lstrip().lower()
        if not (start.startswith("<!doctype html") or start.startswith("<html")):
            return
        if re.search(r'<title[^>]*>[^<]*(?:安全验证|security verification|captcha)', text, re.I) or re.search(
            r'<(?:iframe|div)[^>]+(?:id|src)=[\"\'][^\"\']*(?:red-captcha|captcha-verify|/captcha)', text, re.I
        ):
            raise VerificationRequiredError("XHS returned a verification page", status_code=461)

    @staticmethod
    def _build_query_string(params: Dict) -> str:
        """Build URL query string with encoding matching browser behavior (commas not encoded)"""
        parts = []
        for key, value in params.items():
            value_str = str(value) if value is not None else ""
            parts.append(f"{key}={quote(value_str, safe=',')}")
        return "&".join(parts)

    async def get(self, uri: str, params: Optional[Dict] = None) -> Dict:
        """
        GET request, signs request headers
        Args:
            uri: Request route
            params: Request parameters

        Returns:

        """
        # Build URL manually to ensure query string encoding matches the sign string
        # (httpx's default params encoding differs from browser/XHS frontend behavior)
        if params:
            full_url = f"{self._host}{uri}?{self._build_query_string(params)}"
        else:
            full_url = f"{self._host}{uri}"

        return await self.request(
            method="GET", url=full_url, _signature=(uri, params or {}, None)
        )

    async def post(self, uri: str, data: dict, **kwargs) -> Dict:
        """
        POST request, signs request headers
        Args:
            uri: Request route
            data: Request body parameters

        Returns:

        """
        json_str = json.dumps(data, separators=(",", ":"), ensure_ascii=False)
        return await self.request(
            method="POST",
            url=f"{self._host}{uri}",
            data=json_str,
            _signature=(uri, None, data),
            **kwargs,
        )

    async def query_self(self) -> Optional[Dict]:
        """
        Query self user info to check login state
        Returns:
            Dict: User info if logged in, None otherwise
        """
        uri = "/api/sns/web/v1/user/selfinfo"
        async def probe():
            headers = dict(await self._pre_headers(uri, params={}))
            response = await self.request_guard.send(self, "xhs", "GET", f"{self._host}{uri}",
                headers=headers, client_factory=make_async_client)
            if response.status_code == 401:
                return None
            self._check_access_status(response.status_code, response.headers)
            if response.status_code == 200:
                self.check_verification_html(response.text)
                try:
                    payload = response.json()
                except ValueError as exc:
                    raise DataFetchError("登录检查响应无法解析") from exc
                if not isinstance(payload, dict):
                    raise DataFetchError("登录检查缺少业务状态")
                if str(payload.get("code")) == str(self.IP_ERROR_CODE):
                    raise IPBlockError(self.IP_ERROR_STR)
                if str(payload.get("code")) == str(self.SECURITY_LIMIT_CODE):
                    raise PlatformAccessError("XHS account security restriction, code: 300011")
                await self.request_guard.classify(response)
                if manual_confirmation.get() and (
                    payload.get("success") is not True or (payload.get("data") or {}).get("result", {}).get("success") is not True
                ):
                    raise DataFetchError("账号登录状态尚未确认")
                if not payload.get("success"):
                    utils.logger.warning(
                        "[XiaoHongShuClient.query_self] Login check rejected: "
                        f"code={payload.get('code')}, msg={payload.get('msg', '')}"
                    )
                return payload
            if managed.active():
                raise DataFetchError("登录检查未返回有效响应")
            utils.logger.warning(
                f"[XiaoHongShuClient.query_self] Login check HTTP status: {response.status_code}"
            )
            return None
        return await self._recover_request(probe, "GET", f"{self._host}{uri}", {})

    async def pong(self) -> bool:
        """
        Check if login state is still valid by querying self user info
        Returns:
            bool: True if logged in, False otherwise
        """
        utils.logger.info("[XiaoHongShuClient.pong] Begin to check login state...")
        ping_flag = False
        try:
            self_info: Dict = await self.query_self()
            if self_info and self_info.get("data", {}).get("result", {}).get("success"):
                ping_flag = True
                data = self_info["data"]
                profile = data.get("basic_info") or data.get("user_info") or data
                if isinstance(profile, dict):
                    self.login_nickname = profile.get("nickname") or profile.get("nick_name")
        except (IPBlockError, PlatformAccessError):
            raise
        except Exception as e:
            if managed.active():
                raise
            utils.logger.error(
                f"[XiaoHongShuClient.pong] Check login state failed: {e}, and try to login again..."
            )
            ping_flag = False
        utils.logger.info(f"[XiaoHongShuClient.pong] Login state result: {ping_flag}")
        return ping_flag

    async def update_cookies(self, browser_context: BrowserContext, urls: Optional[list[str]] = None):
        """
        Update cookies method provided by API client, usually called after successful login
        Args:
            browser_context: Browser context object

        Returns:

        """
        cookie_str, cookie_dict = await utils.convert_browser_context_cookies(
            browser_context,
            urls=urls or self.cookie_urls,
        )
        self.headers["Cookie"] = cookie_str
        self.cookie_dict = cookie_dict

    async def get_note_by_keyword(
        self,
        keyword: str,
        search_id: str = get_search_id(),
        page: int = 1,
        page_size: int = 20,
        sort: SearchSortType = SearchSortType.GENERAL,
        note_type: SearchNoteType = SearchNoteType.ALL,
        publish_time: Optional[str] = None,
    ) -> Dict:
        """
        Search notes by keyword
        Args:
            keyword: Keyword parameter
            page: Page number
            page_size: Page data length
            sort: Search result sorting specification
            note_type: Type of note to search

        Returns:

        """
        uri = XHS_SEARCH_PATH
        data = {
            "keyword": keyword,
            "page": page,
            "page_size": page_size,
            "search_id": search_id,
            "sort": sort.value,
            "note_type": note_type.value,
        }
        if publish_time is not None:
            if publish_time not in ("一天内", "一周内", "半年内"):
                raise ValueError("Unsupported XHS native publication window")
            data["filters"] = [{"type": "filter_note_time", "tags": [publish_time]}]
        return await self.post(uri, data)

    async def get_note_by_id(
        self,
        note_id: str,
        xsec_source: str,
        xsec_token: str,
    ) -> Dict:
        """
        Get note detail API
        Args:
            note_id: Note ID
            xsec_source: Channel source
            xsec_token: Token returned from search keyword result list

        Returns:

        """
        if xsec_source == "":
            xsec_source = "pc_search"

        data = {
            "source_note_id": note_id,
            "image_formats": ["jpg", "webp", "avif"],
            "extra": {"need_body_topic": 1},
            "xsec_source": xsec_source,
            "xsec_token": xsec_token,
        }
        uri = "/api/sns/web/v1/feed"
        res = await self.post(uri, data)
        if res and res.get("items"):
            res_dict: Dict = res["items"][0]["note_card"]
            return res_dict
        # When crawling frequently, some notes may have results while others don't
        utils.logger.error(
            f"[XiaoHongShuClient.get_note_by_id] get note id:{note_id} empty and res:{res}"
        )
        return dict()

    async def get_share_location(self, note_id: str, source: str, token: str) -> str:
        return (await self.get_share_metadata(note_id, source, token)).get("location", "")

    async def get_share_metadata(self, note_id: str, source: str, token: str) -> Dict:
        async def original_request():
            return await self._get_share_metadata_once(note_id, source, token)
        result = await self._recover_request(
            original_request, "GET", f"{self._domain}/discovery/item/{note_id}", {}
        )
        self.last_metadata_failure = result.pop('_failure', None)
        self.last_metadata_matched = result.pop("_matched_note", False)
        return result

    async def _get_share_metadata_once(self, note_id: str, source: str, token: str) -> Dict:
        """Read the mobile share representation using the current first-party session."""
        if self._domain != "https://www.xiaohongshu.com" or not re.fullmatch(r"[0-9a-f]{24}", note_id):
            return {'_failure': 'skipped'}
        await self.request_guard.before_request("xhs", "metadata")
        params = {k: v for k, v in (("xsec_source", source), ("xsec_token", token)) if v}
        try:
            response = await self.playwright_page.request.get(
                f"{self._domain}/discovery/item/{note_id}",
                params=params,
                headers={"Accept": "text/html"},
                max_redirects=0,
                timeout=min(self.timeout, 12) * 1000,
            )
        except PlaywrightError:
            return {'_failure': 'network'}
        try:
            await self.request_guard.archive_response(
                raw_archive.capture_playwright("xhs", "GET", f"{self._domain}/discovery/item/{note_id}", response),
                response.status, response.headers,
            )
            self._check_access_status(response.status, response.headers)
            if response.status != 200:
                return {'_failure': 'network'}
            text = await response.text()
            self.check_verification_html(text)
            if "text/html" not in response.headers.get("content-type", "").lower():
                return {'_failure': 'parse'}
            return extract_share_metadata(note_id, text, include_match=True) or {'_failure': 'parse'}
        except PlaywrightError:
            return {'_failure': 'network'}
        finally:
            await response.dispose()

    async def get_note_comments(
        self,
        note_id: str,
        xsec_token: str,
        cursor: str = "",
    ) -> Dict:
        """
        Get first-level comments API
        Args:
            note_id: Note ID
            xsec_token: Verification token
            cursor: Pagination cursor

        Returns:

        """
        uri = "/api/sns/web/v2/comment/page"
        params = {
            "note_id": note_id,
            "cursor": cursor,
            "top_comment_id": "",
            "image_formats": "jpg,webp,avif",
            "xsec_token": xsec_token,
        }
        return await self.get(uri, params)

    async def get_note_sub_comments(
        self,
        note_id: str,
        root_comment_id: str,
        xsec_token: str,
        num: int = 10,
        cursor: str = "",
    ):
        """
        Get sub-comments under specified parent comment API
        Args:
            note_id: Post ID of sub-comments
            root_comment_id: Root comment ID
            xsec_token: Verification token
            num: Pagination quantity
            cursor: Pagination cursor

        Returns:

        """
        uri = "/api/sns/web/v2/comment/sub/page"
        params = {
            "note_id": note_id,
            "root_comment_id": root_comment_id,
            "num": str(num),
            "cursor": cursor,
            "image_formats": "jpg,webp,avif",
            "top_comment_id": "",
            "xsec_token": xsec_token,
        }
        return await self.get(uri, params)

    async def get_note_all_comments(
        self,
        note_id: str,
        xsec_token: str,
        crawl_interval: float = 1.0,
        callback: Optional[Callable] = None,
        max_count: int = 10,
    ) -> List[Dict]:
        """
        Get all first-level comments under specified note, this method will continuously find all comment information under a post
        Args:
            note_id: Note ID
            xsec_token: Verification token
            crawl_interval: Crawl delay per note (seconds)
            callback: Callback after one note crawl ends
            max_count: Maximum number of comments to crawl per note
        Returns:

        """
        result = []
        comments_has_more = True
        state = await managed.progress("comments",note_id)
        comments_has_more = not state.get("done")
        if managed.active() and (await managed.full("comment", note_id) or not await managed.admitted(note_id)): return []
        comments_cursor = state.get("cursor", "")
        progress = managed.PageProgress(comments_cursor)
        while comments_has_more and len(result) < max_count:
            comments_res = await self.get_note_comments(
                note_id=note_id, xsec_token=xsec_token, cursor=comments_cursor
            )
            comments_has_more = comments_res.get("has_more", False)
            comments_cursor = comments_res.get("cursor", "")
            if not isinstance(comments_res.get("comments"), list):
                if managed.active():
                    raise DataFetchError("评论响应缺少列表")
                utils.logger.info(
                    f"[XiaoHongShuClient.get_note_all_comments] No 'comments' key found in response: {comments_res}"
                )
                break
            comments = comments_res["comments"]
            progress.check((item.get("id") for item in comments), cursor=comments_cursor, more=comments_has_more)
            if len(result) + len(comments) > max_count:
                comments = comments[: max_count - len(result)]
            if callback:
                await callback(note_id, comments)
            await asyncio.sleep(crawl_interval)
            result.extend(comments)
            sub_comments = await self.get_comments_all_sub_comments(
                comments=comments,
                xsec_token=xsec_token,
                crawl_interval=crawl_interval,
                callback=callback,
            )
            result.extend(sub_comments)
            await managed.checkpoint("comments",note_id,cursor=comments_cursor,done=not comments_has_more)
            if await managed.full("comment", note_id): break
        return result

    async def get_comments_all_sub_comments(
        self,
        comments: List[Dict],
        xsec_token: str,
        crawl_interval: float = 1.0,
        callback: Optional[Callable] = None,
    ) -> List[Dict]:
        """
        Get all second-level comments under specified first-level comments, this method will continuously find all second-level comment information under first-level comments
        Args:
            comments: Comment list
            xsec_token: Verification token
            crawl_interval: Crawl delay per comment (seconds)
            callback: Callback after one comment crawl ends

        Returns:

        """
        if not config.ENABLE_GET_SUB_COMMENTS:
            utils.logger.info(
                f"[XiaoHongShuCrawler.get_comments_all_sub_comments] Crawling sub_comment mode is not enabled"
            )
            return []

        result = []
        for comment in comments:
            try:
                note_id = comment.get("note_id")
                sub_comments = comment.get("sub_comments")
                if sub_comments and callback:
                    await callback(note_id, sub_comments)

                sub_comment_has_more = comment.get("sub_comment_has_more")
                if not sub_comment_has_more:
                    continue

                root_comment_id = comment.get("id")
                sub_comment_cursor = comment.get("sub_comment_cursor")

                state = await managed.progress("replies",root_comment_id)
                sub_comment_cursor = state.get("cursor",sub_comment_cursor)
                replies = managed.PageProgress(sub_comment_cursor)
                while sub_comment_has_more and not state.get("done") and not await managed.full("comment", note_id):
                    try:
                        comments_res = await self.get_note_sub_comments(
                            note_id=note_id,
                            root_comment_id=root_comment_id,
                            xsec_token=xsec_token,
                            num=10,
                            cursor=sub_comment_cursor,
                        )

                        if comments_res is None:
                            if managed.active():
                                raise DataFetchError("回复响应为空")
                            utils.logger.info(
                                f"[XiaoHongShuClient.get_comments_all_sub_comments] No response found for note_id: {note_id}"
                            )
                            break
                        sub_comment_has_more = comments_res.get("has_more", False)
                        sub_comment_cursor = comments_res.get("cursor", "")
                        if not isinstance(comments_res.get("comments"), list):
                            if managed.active():
                                raise DataFetchError("回复响应缺少列表")
                            utils.logger.info(
                                f"[XiaoHongShuClient.get_comments_all_sub_comments] No 'comments' key found in response: {comments_res}"
                            )
                            break
                        comments = comments_res["comments"]
                        replies.check((item.get("id") for item in comments), cursor=sub_comment_cursor, more=sub_comment_has_more)
                        if callback:
                            await callback(note_id, comments)
                        await asyncio.sleep(crawl_interval)
                        result.extend(comments)
                        await managed.checkpoint("replies",root_comment_id,cursor=sub_comment_cursor,done=not sub_comment_has_more)
                    except DataFetchError as e:
                        if managed.active():
                            raise
                        utils.logger.warning(
                            f"[XiaoHongShuClient.get_comments_all_sub_comments] Failed to get sub-comments for note_id: {note_id}, root_comment_id: {root_comment_id}, error: {e}. Skipping this comment's sub-comments."
                        )
                        break  # Break out of the sub-comment acquisition loop of the current comment and continue processing the next comment
                    except Exception as e:
                        if managed.active():
                            raise
                        utils.logger.error(
                            f"[XiaoHongShuClient.get_comments_all_sub_comments] Unexpected error when getting sub-comments for note_id: {note_id}, root_comment_id: {root_comment_id}, error: {e}"
                        )
                        break
            except Exception as e:
                if managed.active():
                    raise
                utils.logger.error(
                    f"[XiaoHongShuClient.get_comments_all_sub_comments] Error processing comment: {comment.get('id', 'unknown')}, error: {e}. Continuing with next comment."
                )
                continue  # Continue to next comment
        return result

    async def get_creator_info(
        self, user_id: str, xsec_token: str = "", xsec_source: str = ""
    ) -> Dict:
        """
        Get user profile brief information by parsing user homepage HTML
        The PC user homepage has window.__INITIAL_STATE__ variable, just parse it

        Args:
            user_id: User ID
            xsec_token: Verification token (optional, pass if included in URL)
            xsec_source: Channel source (optional, pass if included in URL)

        Returns:
            Dict: Creator information
        """
        # Build URI, add xsec parameters to URL if available
        uri = f"/user/profile/{user_id}"
        if xsec_token and xsec_source:
            uri = f"{uri}?xsec_token={xsec_token}&xsec_source={xsec_source}"

        html_content = await self.request(
            "GET", self._domain + uri, return_response=True, headers=self.headers
        )
        return self._extractor.extract_creator_info_from_html(html_content)

    async def get_notes_by_creator(
        self,
        creator: str,
        cursor: str,
        page_size: int = 30,
        xsec_token: str = "",
        xsec_source: str = "pc_feed",
    ) -> Dict:
        """
        Get creator's notes
        Args:
            creator: Creator ID
            cursor: Last note ID from previous page
            page_size: Page data length
            xsec_token: Verification token
            xsec_source: Channel source

        Returns:

        """
        uri = f"/api/sns/web/v1/user_posted"
        params = {
            "num": page_size,
            "cursor": cursor,
            "user_id": creator,
            "image_formats": "jpg,webp,avif",
            "xsec_token": xsec_token,
            "xsec_source": xsec_source,
        }
        return await self.get(uri, params)

    async def get_all_notes_by_creator(
        self,
        user_id: str,
        crawl_interval: float = 1.0,
        callback: Optional[Callable] = None,
        xsec_token: str = "",
        xsec_source: str = "pc_feed",
    ) -> List[Dict]:
        """
        Get all posts published by specified user, this method will continuously find all post information under a user
        Args:
            user_id: User ID
            crawl_interval: Crawl delay (seconds)
            callback: Update callback function after one pagination crawl ends
            xsec_token: Verification token
            xsec_source: Channel source

        Returns:

        """
        result = []
        notes_has_more = True
        state = await managed.progress("creator")
        notes_has_more = not state.get("done")
        notes_cursor = state.get("cursor", "")
        progress = managed.PageProgress(notes_cursor)
        while notes_has_more and (managed.active() or len(result) < config.CRAWLER_MAX_NOTES_COUNT):
            notes_res = await self.get_notes_by_creator(
                user_id, notes_cursor, xsec_token=xsec_token, xsec_source=xsec_source
            )
            if managed.active() and (not notes_res or not isinstance(notes_res.get("notes"), list)):
                raise DataFetchError("作者响应缺少笔记列表")
            if not notes_res:
                utils.logger.error(
                    f"[XiaoHongShuClient.get_notes_by_creator] The current creator may have been banned by xhs, so they cannot access the data."
                )
                break

            notes_has_more = notes_res.get("has_more", False)
            notes_cursor = notes_res.get("cursor", "")
            if "notes" not in notes_res:
                utils.logger.info(
                    f"[XiaoHongShuClient.get_all_notes_by_creator] No 'notes' key found in response: {notes_res}"
                )
                break

            notes = notes_res["notes"]
            progress.check((item.get("note_id") for item in notes), cursor=notes_cursor, more=notes_has_more)
            utils.logger.info(
                f"[XiaoHongShuClient.get_all_notes_by_creator] got user_id:{user_id} notes len : {len(notes)}"
            )

            remaining = config.CRAWLER_MAX_NOTES_COUNT - len(result)
            if not managed.active() and remaining <= 0:
                break

            notes_to_add = notes if managed.active() else notes[:remaining]
            metrics = managed.begin_page()
            if callback:
                await callback(notes_to_add)

            await managed.checkpoint("creator",cursor=notes_cursor,done=not notes_has_more,metrics=metrics)
            result.extend(notes_to_add)
            if await managed.full("content"): break
            await asyncio.sleep(crawl_interval)

        utils.logger.info(
            f"[XiaoHongShuClient.get_all_notes_by_creator] Finished getting notes for user {user_id}, total: {len(result)}"
        )
        return result

    async def get_note_short_url(self, note_id: str) -> Dict:
        """
        Get note short URL
        Args:
            note_id: Note ID

        Returns:

        """
        uri = f"/api/sns/web/short_url"
        data = {"original_url": f"{self._domain}/discovery/item/{note_id}"}
        return await self.post(uri, data=data, return_response=True)

    async def get_note_by_id_from_html(
        self,
        note_id: str,
        xsec_source: str,
        xsec_token: str,
        enable_cookie: bool = False,
    ) -> Optional[Dict]:
        """
        Get note details by parsing note detail page HTML, this interface may fail, retry 3 times here
        copy from https://github.com/ReaJason/xhs/blob/eb1c5a0213f6fbb592f0a2897ee552847c69ea2d/xhs/core.py#L217-L259
        thanks for ReaJason
        Args:
            note_id:
            xsec_source:
            xsec_token:
            enable_cookie:

        Returns:

        """
        url = (
            f"{self._domain}/explore/"
            + note_id
            + f"?xsec_token={xsec_token}&xsec_source={xsec_source}"
        )
        copy_headers = self.headers.copy()
        if not enable_cookie:
            del copy_headers["Cookie"]

        html = await self.request(
            method="GET", url=url, return_response=True, headers=copy_headers
        )

        return self._extractor.extract_note_detail_from_html(note_id, html)
