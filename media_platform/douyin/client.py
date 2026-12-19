# -*- coding: utf-8 -*-
# Copyright (c) 2025 relakkes@gmail.com
#
# This file is part of MediaCrawler project.
# Repository: https://github.com/NanmiCoder/MediaCrawler/blob/main/media_platform/douyin/client.py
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
import copy
import json
import urllib.parse
from typing import TYPE_CHECKING, Any, Callable, Dict, Union, Optional

import httpx
from playwright.async_api import BrowserContext

from base.base_crawler import AbstractApiClient
from proxy.proxy_mixin import ProxyRefreshMixin
from database import task_mapping as managed
from tools import utils
from tools.httpx_util import make_async_client
from tools.request_guard import RequestGuard
from var import request_keyword_var

if TYPE_CHECKING:
    from proxy.proxy_ip_pool import ProxyIpPool

from .exception import *
from .field import *
from .help import *

SEARCH_PAGE_SIZE = 15


def validate_business_result(url, params, payload):
    """Validate the requested operation before it can confirm recovery or advance a page."""
    if not isinstance(payload, dict) or str(payload.get("status_code")) != "0":
        raise DataFetchError("抖音返回未知业务错误")
    path = urllib.parse.urlsplit(url).path.rstrip("/")
    if path.endswith("/aweme/detail"):
        item = payload.get("aweme_detail")
        if not isinstance(item, dict) or not item.get("aweme_id") or str(item["aweme_id"]) != str(params.get("aweme_id")):
            raise DataFetchError("详情未返回目标作品")
    elif path.endswith("/user/profile/other"):
        user = payload.get("user")
        if not isinstance(user, dict) or not user or user.get("sec_uid") != params.get("sec_user_id"):
            raise DataFetchError("作者信息与目标不匹配")
    else:
        field = {
            "general/search/single": "data",
            "comment/list": "comments",
            "comment/list/reply": "comments",
            "aweme/post": "aweme_list",
        }.get(path.partition("/web/")[2])
        if field and not isinstance(payload.get(field), list):
            raise DataFetchError("抖音响应缺少当前操作的结果列表")
        if field and not payload[field] and payload.get("has_more") in (1, "1"):
            raise DataFetchError("结果为空但平台仍标记有下一页")


class DouYinClient(AbstractApiClient, ProxyRefreshMixin):

    def __init__(
        self,
        timeout=60,  # If the crawl media option is turned on, Douyin’s short videos will require a longer timeout.
        proxy=None,
        *,
        headers: Dict,
        playwright_page: Optional[Page],
        cookie_dict: Dict,
        proxy_ip_pool: Optional["ProxyIpPool"] = None,
    ):
        self.proxy = proxy
        self.request_guard = RequestGuard()
        self.timeout = timeout
        self.headers = headers
        uifid = cookie_dict.get("UIFID") or cookie_dict.get("UIFID_TEMP", "")
        if uifid:
            self.headers.setdefault("uifid", uifid)
        self._host = "https://www.douyin.com"
        self.cookie_urls = [
            "https://douyin.com",
            self._host,
            "https://creator.douyin.com",
            "https://douhot.douyin.com",
            "https://live.douyin.com",
        ]
        self.playwright_page = playwright_page
        self.cookie_dict = cookie_dict
        # Initialize proxy pool (from ProxyRefreshMixin)
        self.init_proxy_pool(proxy_ip_pool)

    async def __process_req_params(
        self,
        uri: str,
        params: Optional[Dict] = None,
        headers: Optional[Dict] = None,
        request_method="GET",
    ):

        if not params:
            return
        headers = headers or self.headers
        local_storage: Dict = await self.playwright_page.evaluate("() => window.localStorage")  # type: ignore
        common_params = {
            "device_platform": "webapp",
            "aid": "6383",
            "channel": "channel_pc_web",
            "version_code": "190600",
            "version_name": "19.6.0",
            "update_version_code": "170400",
            "pc_client_type": "1",
            "platform": "PC",
            "webid": get_web_id(),
            "msToken": local_storage.get("xmst"),
        }
        from tools.browser_environment import browser_metadata
        environment = await browser_metadata(self.playwright_page)
        mapping = {"browser_language": "language", "browser_platform": "platform",
                   "cpu_core_num": "hardwareConcurrency", "device_memory": "deviceMemory",
                   "screen_width": "screenWidth", "screen_height": "screenHeight"}
        for parameter, actual in mapping.items():
            if environment.get(actual) is not None:
                common_params[parameter] = str(environment[actual])
        common_params["cookie_enabled"] = str(environment.get("cookieEnabled", False)).lower()
        common_params["browser_online"] = str(environment.get("onLine", False)).lower()
        import re
        chrome = re.search(r"Chrome/([\d.]+)", environment.get("userAgent", ""))
        if chrome:
            common_params.update(browser_name="Chrome", browser_version=chrome.group(1))
        params.update(common_params)
        query_string = urllib.parse.urlencode(params)

        # 20240927 a-bogus update (JS version)
        post_data = {}
        if request_method == "POST":
            post_data = params

        if "/v1/web/general/search" not in uri:
            a_bogus = await get_a_bogus(uri, query_string, post_data, headers["User-Agent"], self.playwright_page)
            params["a_bogus"] = a_bogus

    async def request(self, method, url, **kwargs):
        async def operation():
            return await self._request_once(method, url, **kwargs)
        return await self.request_guard.run(operation, self)

    async def _request_once(self, method, url, **kwargs):
        await managed.boundary()
        # Check whether the proxy has expired before each request
        if self._proxy_ip_pool and self._proxy_ip_pool.is_current_proxy_expired():
            raise managed.BoundaryExit("proxy_expired")

        response = await self.request_guard.send(self, "dy", method, url, client_factory=make_async_client, **kwargs)
        await self.request_guard.classify(response)

        try:
            if response.text == "" or response.text == "blocked":
                utils.logger.error(f"request params incrr, response.text: {response.text}")
                raise Exception("account blocked")
            payload = response.json()
        except Exception as e:
            raise DataFetchError("平台响应无法解析") from e
        if managed.active():
            validate_business_result(url, kwargs.get("params") or {}, payload)
        elif not isinstance(payload, dict) or str(payload.get("status_code", 0)) != "0":
            raise DataFetchError("抖音返回未知业务错误")
        return payload

    async def get(self, uri: str, params: Optional[Dict] = None, headers: Optional[Dict] = None):
        """
        GET请求
        """
        await self.__process_req_params(uri, params, headers)
        headers = headers or self.headers
        return await self.request(method="GET", url=f"{self._host}{uri}", params=params, headers=headers)

    async def post(self, uri: str, data: dict, headers: Optional[Dict] = None):
        await self.__process_req_params(uri, data, headers)
        headers = headers or self.headers
        return await self.request(method="POST", url=f"{self._host}{uri}", data=data, headers=headers)

    async def pong(self, browser_context: BrowserContext) -> bool:
        local_storage = await self.playwright_page.evaluate("() => window.localStorage")
        if local_storage.get("HasUserLogin", "") == "1":
            return True

        _, cookie_dict = await utils.convert_browser_context_cookies(
            browser_context,
            urls=self.cookie_urls,
        )
        return cookie_dict.get("LOGIN_STATUS") == "1"

    async def update_cookies(self, browser_context: BrowserContext, urls: Optional[list[str]] = None):
        cookie_str, cookie_dict = await utils.convert_browser_context_cookies(
            browser_context,
            urls=urls or self.cookie_urls,
        )
        self.headers["Cookie"] = cookie_str
        self.cookie_dict = cookie_dict

    async def search_info_by_keyword(
        self,
        keyword: str,
        offset: int = 0,
        search_channel: SearchChannelType = SearchChannelType.GENERAL,
        sort_type: SearchSortType = SearchSortType.GENERAL,
        publish_time: PublishTimeType = PublishTimeType.UNLIMITED,
        search_id: str = "",
    ):
        """
        DouYin Web Search API
        :param keyword:
        :param offset:
        :param search_channel:
        :param sort_type:
        :param publish_time: ·
        :param search_id: ·
        :return:
        """
        query_params = {
            'search_channel': search_channel.value,
            'enable_history': '1',
            'keyword': keyword,
            'search_source': 'tab_search',
            'query_correct_type': '1',
            'is_filter_search': '0',
            'from_group_id': '7378810571505847586',
            'offset': offset,
            'count': str(SEARCH_PAGE_SIZE),
            'need_filter_settings': '1',
            'list_type': 'multi',
            'search_id': search_id,
        }
        if sort_type.value != SearchSortType.GENERAL.value or publish_time.value != PublishTimeType.UNLIMITED.value:
            query_params["filter_selected"] = json.dumps({"sort_type": str(sort_type.value), "publish_time": str(publish_time.value)})
            query_params["is_filter_search"] = 1
            query_params["search_source"] = "tab_search"
        referer_url = f"https://www.douyin.com/search/{keyword}?aid=f594bbd9-a0e2-4651-9319-ebe3cb6298c1&type=general"
        headers = copy.copy(self.headers)
        headers["Referer"] = urllib.parse.quote(referer_url, safe=':/')
        return await self.get("/aweme/v1/web/general/search/single/", query_params, headers=headers)

    async def get_video_by_id(self, aweme_id: str) -> Any:
        """
        DouYin Video Detail API
        :param aweme_id:
        :return:
        """
        # 抖音 detail 接口的 Argus 风控要求这两个参数成套出现，缺一则直接 403
        # （响应体为 "Blocked by ArgusSecurityPlugin Uifid Not Found"）：
        #   uifid         = UIFID cookie，没有时退到 UIFID_TEMP
        #   verifyFp / fp = s_v_web_id cookie
        # 必须用 cookie 里的 s_v_web_id：实测 uifid 搭配自生成的 verifyFp 会被判成
        # "Signature Not Found"，两者同源才能通过。
        s_v_web_id = self.cookie_dict.get("s_v_web_id", "")
        params = {
            "aweme_id": aweme_id,
            "uifid": self.cookie_dict.get("UIFID") or self.cookie_dict.get("UIFID_TEMP", ""),
            "verifyFp": s_v_web_id,
            "fp": s_v_web_id,
        }
        headers = copy.copy(self.headers)
        del headers["Origin"]
        res = await self.get("/aweme/v1/web/aweme/detail/", params, headers)
        return res.get("aweme_detail", {})

    async def get_aweme_comments(self, aweme_id: str, cursor: int = 0):
        """get note comments

        """
        uri = "/aweme/v1/web/comment/list/"
        params = {"aweme_id": aweme_id, "cursor": cursor, "count": 20, "item_type": 0}
        keywords = request_keyword_var.get()
        referer_url = "https://www.douyin.com/search/" + keywords + '?aid=3a3cec5a-9e27-4040-b6aa-ef548c2c1138&publish_time=0&sort_type=0&source=search_history&type=general'
        headers = copy.copy(self.headers)
        headers["Referer"] = urllib.parse.quote(referer_url, safe=':/')
        return await self.get(uri, params)

    async def get_sub_comments(self, aweme_id: str, comment_id: str, cursor: int = 0):
        """
            获取子评论
        """
        uri = "/aweme/v1/web/comment/list/reply/"
        params = {
            'comment_id': comment_id,
            "cursor": cursor,
            "count": 20,
            "item_type": 0,
            "item_id": aweme_id,
        }
        keywords = request_keyword_var.get()
        referer_url = "https://www.douyin.com/search/" + keywords + '?aid=3a3cec5a-9e27-4040-b6aa-ef548c2c1138&publish_time=0&sort_type=0&source=search_history&type=general'
        headers = copy.copy(self.headers)
        headers["Referer"] = urllib.parse.quote(referer_url, safe=':/')
        return await self.get(uri, params)

    async def get_aweme_all_comments(
        self,
        aweme_id: str,
        crawl_interval: float = 1.0,
        is_fetch_sub_comments=False,
        callback: Optional[Callable] = None,
        max_count: int = 10,
    ):
        """
        获取帖子的所有评论，包括子评论
        :param aweme_id: 帖子ID
        :param crawl_interval: 抓取间隔
        :param is_fetch_sub_comments: 是否抓取子评论
        :param callback: 回调函数，用于处理抓取到的评论
        :param max_count: 一次帖子爬取的最大评论数量
        :return: 评论列表
        """
        result = []
        comments_has_more = 1
        state = await managed.progress("comments",aweme_id)
        comments_has_more = not state.get("done")
        if managed.active() and (await managed.full("comment", aweme_id) or not await managed.admitted(aweme_id)): return []
        comments_cursor = state.get("cursor",0)
        progress = managed.PageProgress(comments_cursor)
        while comments_has_more and len(result) < max_count:
            comments_res = await self.get_aweme_comments(aweme_id, comments_cursor)
            if managed.active() and "comments" not in comments_res:
                raise DataFetchError("评论响应缺少列表")
            comments_has_more = comments_res.get("has_more") in (1, "1")
            comments_cursor = comments_res.get("cursor", 0)
            comments = comments_res.get("comments") or []
            progress.check((item.get("cid") for item in comments), cursor=comments_cursor, more=comments_has_more)
            if not comments:
                if comments_has_more:
                    raise DataFetchError("评论为空但平台仍标记有下一页")
                await managed.checkpoint("comments", aweme_id, cursor=comments_cursor, done=True)
                break
            if len(result) + len(comments) > max_count:
                comments = comments[:max_count - len(result)]
            result.extend(comments)
            if callback:  # If there is a callback function, execute the callback function
                await callback(aweme_id, comments)

            await asyncio.sleep(crawl_interval)
            if not is_fetch_sub_comments:
                await managed.checkpoint("comments",aweme_id,cursor=comments_cursor,done=not comments_has_more)
                if await managed.full("comment", aweme_id): break
                continue
            # Get secondary reviews
            for comment in comments:
                reply_comment_total = comment.get("reply_comment_total")

                if reply_comment_total and reply_comment_total > 0:
                    comment_id = comment.get("cid")
                    sub_comments_has_more = 1
                    state = await managed.progress("replies",comment_id)
                    sub_comments_has_more = not state.get("done")
                    sub_comments_cursor = state.get("cursor",0)
                    replies = managed.PageProgress(sub_comments_cursor)
                    while sub_comments_has_more and not await managed.full("comment", aweme_id):
                        sub_comments_res = await self.get_sub_comments(aweme_id, comment_id, sub_comments_cursor)
                        if managed.active() and "comments" not in sub_comments_res:
                            raise DataFetchError("回复响应缺少列表")
                        sub_comments_has_more = sub_comments_res.get("has_more") in (1, "1")
                        sub_comments_cursor = sub_comments_res.get("cursor", 0)
                        sub_comments = sub_comments_res.get("comments") or []
                        replies.check((item.get("cid") for item in sub_comments), cursor=sub_comments_cursor, more=sub_comments_has_more)

                        if not sub_comments:
                            if sub_comments_has_more:
                                raise DataFetchError("回复为空但平台仍标记有下一页")
                            await managed.checkpoint("replies", comment_id, cursor=sub_comments_cursor, done=True)
                            break
                        result.extend(sub_comments)
                        if callback:  # If there is a callback function, execute the callback function
                            await callback(aweme_id, sub_comments)
                        await managed.checkpoint("replies",comment_id,cursor=sub_comments_cursor,done=not sub_comments_has_more)
                        if await managed.full("comment", aweme_id): break
                        await asyncio.sleep(crawl_interval)
            await managed.checkpoint("comments",aweme_id,cursor=comments_cursor,done=not comments_has_more)
            if await managed.full("comment", aweme_id): break
        return result

    async def get_user_info(self, sec_user_id: str):
        uri = "/aweme/v1/web/user/profile/other/"
        params = {
            "sec_user_id": sec_user_id,
            "publish_video_strategy_type": 2,
            "personal_center_strategy": 1,
        }
        return await self.get(uri, params)

    async def get_user_aweme_posts(self, sec_user_id: str, max_cursor: str = "") -> Dict:
        uri = "/aweme/v1/web/aweme/post/"
        params = {
            "sec_user_id": sec_user_id,
            "count": 18,
            "max_cursor": max_cursor,
            "locate_query": "false",
            "publish_video_strategy_type": 2,
        }
        return await self.get(uri, params)

    async def get_all_user_aweme_posts(self, sec_user_id: str, callback: Optional[Callable] = None):
        posts_has_more = 1
        state = await managed.progress("creator")
        posts_has_more = int(not state.get("done"))
        max_cursor = state.get("cursor", "")
        progress = managed.PageProgress(max_cursor)
        result = []
        while posts_has_more == 1:
            aweme_post_res = await self.get_user_aweme_posts(sec_user_id, max_cursor)
            if managed.active() and "aweme_list" not in aweme_post_res:
                raise DataFetchError("作者响应缺少作品列表")
            posts_has_more = aweme_post_res.get("has_more") in (1, "1")
            max_cursor = aweme_post_res.get("max_cursor")
            aweme_list = aweme_post_res.get("aweme_list") if aweme_post_res.get("aweme_list") else []
            progress.check((item.get("aweme_id") for item in aweme_list), cursor=max_cursor, more=posts_has_more)
            utils.logger.info(f"[DouYinClient.get_all_user_aweme_posts] get sec_user_id:{sec_user_id} video len : {len(aweme_list)}")
            metrics = managed.begin_page()
            if callback:
                await callback(aweme_list)
            await managed.checkpoint("creator",cursor=max_cursor,done=not posts_has_more,metrics=metrics)
            result.extend(aweme_list)
            if await managed.full("content"): break
        return result

    async def resolve_short_url(self, short_url: str) -> str:
        """
        解析抖音短链接,获取重定向后的真实URL
        Args:
            short_url: 短链接,如 https://v.douyin.com/iF12345ABC/
        Returns:
            重定向后的完整URL
        """
        async def operation():
            response = await self.request_guard.send(self, "dy", "GET", short_url,
                                                     client_factory=make_async_client, follow_redirects=False)
            await self.request_guard.classify(response, allow_redirect=True)
            location = response.headers.get("location")
            if response.status_code not in (301, 302, 303, 307, 308) or not location:
                raise DataFetchError("短链接未返回有效目标")
            return location

        try:
            return await self.request_guard.run(operation, self)
        except Exception:
            if managed.active():
                raise
            return ""
