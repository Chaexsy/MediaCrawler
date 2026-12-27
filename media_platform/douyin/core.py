# -*- coding: utf-8 -*-
# Copyright (c) 2025 relakkes@gmail.com
#
# This file is part of MediaCrawler project.
# Repository: https://github.com/NanmiCoder/MediaCrawler/blob/main/media_platform/douyin/core.py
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
import os
import random
from asyncio import Task
from typing import Any, Dict, List, Optional, Tuple

from playwright.async_api import (
    BrowserContext,
    BrowserType,
    Page,
    Playwright,
    async_playwright,
)

import config
from database import task_mapping as managed, lead_state, content_intake
from base.base_crawler import AbstractCrawler
from media_downloader import MediaDownloader, MediaType
from proxy.proxy_ip_pool import IpInfoModel, create_ip_pool
from store import douyin as douyin_store
from tools import utils
from tools.account_identity import confirm_login
from tools.request_guard import guarded_navigation
from tools.cdp_browser import CDPBrowserManager
from var import crawler_type_var, source_keyword_var

from . import media as douyin_media
from .client import DouYinClient, SEARCH_PAGE_SIZE
from .exception import DataFetchError
from .field import SearchChannelType, SearchSortType, PublishTimeType
from .help import parse_video_info_from_url, parse_creator_info_from_url
from .login import DouYinLogin


class DouYinCrawler(AbstractCrawler):
    context_page: Page
    dy_client: DouYinClient
    browser_context: BrowserContext
    cdp_manager: Optional[CDPBrowserManager]

    def __init__(self) -> None:
        self.index_url = "https://www.douyin.com"
        self.cookie_urls = [
            "https://douyin.com",
            self.index_url,
            "https://creator.douyin.com",
            "https://douhot.douyin.com",
            "https://live.douyin.com",
        ]
        self.cdp_manager = None
        self.ip_proxy_pool = None  # Proxy IP pool for automatic proxy refresh
        self._media_downloader: Optional[MediaDownloader] = None

    async def start(self) -> None:
        playwright_proxy_format, httpx_proxy_format = None, None
        if config.ENABLE_IP_PROXY:
            self.ip_proxy_pool = await create_ip_pool(config.IP_PROXY_POOL_COUNT, enable_validate_ip=True)
            ip_proxy_info: IpInfoModel = await self.ip_proxy_pool.get_proxy()
            playwright_proxy_format, httpx_proxy_format = utils.format_proxy_info(ip_proxy_info)

        async with async_playwright() as playwright:
            self.browser_context = await self.launch_browser(playwright.chromium, playwright_proxy_format, None, headless=False)

            self.context_page = await self.browser_context.new_page()
            self.user_agent = await self.context_page.evaluate("() => navigator.userAgent")
            await guarded_navigation(self.context_page, self.index_url, "dy")

            self.dy_client = await self.create_douyin_client(httpx_proxy_format)
            if not await self.dy_client.pong(browser_context=self.browser_context):
                await managed.login_state(False)
                login_obj = DouYinLogin(
                    login_type=config.LOGIN_TYPE,
                    login_phone="",  # you phone number
                    browser_context=self.browser_context,
                    context_page=self.context_page,
                    cookie_str=config.COOKIES,
                )
                await login_obj.begin()
                await self.dy_client.update_cookies(
                    browser_context=self.browser_context,
                    urls=self.cookie_urls,
                )
                if managed.active() and not await self.dy_client.pong(browser_context=self.browser_context):
                    raise managed.BoundaryExit('awaiting_login')
            if await confirm_login("dy", self.dy_client, self.context_page):
                return
            await self.collect()

    async def collect(self):
        await managed.pending_images(self._get_media_downloader)
        crawler_type_var.set(config.CRAWLER_TYPE)
        if config.CRAWLER_TYPE == "search":
            await self.search()
        elif config.CRAWLER_TYPE == "detail":
            await self.get_specified_awemes()
        elif config.CRAWLER_TYPE == "creator":
            await self.get_creators_and_videos()
        if managed.active() and config.CRAWLER_TYPE in ("search", "creator"):
            await managed.refresh_existing("dy", self.dy_client.get_video_by_id, douyin_store.update_douyin_aweme)
        utils.logger.info("[DouYinCrawler.start] Douyin Crawler finished ...")

    async def search(self) -> None:
        utils.logger.info("[DouYinCrawler.search] Begin search douyin keywords")
        dy_limit_count = SEARCH_PAGE_SIZE
        if not managed.active() and config.CRAWLER_MAX_NOTES_COUNT < dy_limit_count:
            config.CRAWLER_MAX_NOTES_COUNT = dy_limit_count
        start_page = config.START_PAGE  # start page number
        for keyword in config.KEYWORDS.split(","):
            source_keyword_var.set(keyword)
            utils.logger.info(f"[DouYinCrawler.search] Current keyword: {keyword}")
            aweme_list: List[str] = []
            page = start_page if managed.active() else 0
            state = await managed.progress('search')
            if state.get('done'): continue
            dy_search_id = state.get('search_id','')
            offset = state.get('offset',(start_page-1)*dy_limit_count)
            progress = managed.PageProgress(offset)
            while managed.active() or (page - start_page + 1) * dy_limit_count <= config.CRAWLER_MAX_NOTES_COUNT:
                if page < start_page:
                    utils.logger.info(f"[DouYinCrawler.search] Skip {page}")
                    page += 1
                    continue
                try:
                    utils.logger.info(f"[DouYinCrawler.search] search douyin keyword: {keyword}, page: {page}")
                    posts_res = await self.dy_client.search_info_by_keyword(
                        keyword=keyword,
                        offset=offset if managed.active() else (page-1)*dy_limit_count,
                        search_channel=SearchChannelType(getattr(config,"DY_CHANNEL","aweme_general")),
                        sort_type=SearchSortType(int(getattr(config,"DY_SORT",0))),
                        publish_time=PublishTimeType(config.PUBLISH_TIME_TYPE),
                        search_id=dy_search_id,
                    )
                    if (not isinstance(posts_res, dict) or str(posts_res.get("status_code")) != "0"
                            or not isinstance(posts_res.get("data"), list)):
                        raise DataFetchError("抖音搜索返回异常业务码或缺少结果列表")
                    if not posts_res["data"]:
                        if posts_res.get("has_more") in (1, "1"):
                            raise DataFetchError("搜索结果为空但仍标记有下一页")
                        await managed.checkpoint("search", page=page, offset=offset, done=True)
                        break
                except DataFetchError:
                    if managed.active():
                        raise
                    utils.logger.error(f"[DouYinCrawler.search] search douyin keyword: {keyword} failed")
                    break

                page += 1
                dy_search_id = posts_res.get("extra", {}).get("logid", "")
                metrics = managed.begin_page()
                page_items = []
                for post_item in posts_res.get("data"):
                    mix_items = (post_item.get("aweme_mix_info") or {}).get("mix_items")
                    aweme_info = post_item.get("aweme_info") or (mix_items[0] if mix_items else None)
                    if not aweme_info or not aweme_info.get("aweme_id"):
                        managed.count_page("unavailable")
                        continue
                    page_items.append(aweme_info)
                page_aweme_list = [item["aweme_id"] for item in page_items]
                more = posts_res.get("has_more") not in (0, "0", False)
                if managed.active() and getattr(config, 'ROTATION_FIRST_PAGE_ONLY', False):
                    more = False
                next_cursor = posts_res.get("cursor")
                if more and next_cursor in (None, "") and managed.active():
                    raise managed.BoundaryExit("pagination_stalled")
                offset = int(next_cursor) if next_cursor not in (None, "") else offset + dy_limit_count
                progress.check(page_aweme_list, cursor=offset, more=more)
                aweme_list.extend(page_aweme_list)
                observation = lead_state.latest.get()
                for aweme_info in page_items:
                    if managed.active():
                        aweme_info['_observation'] = observation
                    if (not aweme_info.get('desc') and not lead_state.explicit_withdrawal(aweme_info)
                            and await content_intake.may_fetch_description()):
                        identity = str(aweme_info['aweme_id'])
                        if await content_intake.skip_detail('dy', identity, aweme_info):
                            continue
                        aweme_info = await self.get_aweme_detail(identity, asyncio.Semaphore(1))
                    await douyin_store.update_douyin_aweme(aweme_item=aweme_info)
                    await self.download_media(aweme_item=aweme_info)
                
                # Batch get note comments for the current page
                await self.batch_get_note_comments(page_aweme_list)

                done = await managed.full('content') or not more
                await managed.checkpoint('search', page=page, offset=offset, search_id=dy_search_id, done=done, completed_page=page-1, metrics=metrics)
                if done:
                    break
                # Sleep after each page navigation
                await asyncio.sleep(config.CRAWLER_MAX_SLEEP_SEC)
                utils.logger.info(f"[DouYinCrawler.search] Sleeping for {config.CRAWLER_MAX_SLEEP_SEC} seconds after page {page-1}")
            utils.logger.info(f"[DouYinCrawler.search] keyword:{keyword}, aweme_list:{aweme_list}")

    async def get_specified_awemes(self):
        """Get the information and comments of the specified post from URLs or IDs"""
        utils.logger.info("[DouYinCrawler.get_specified_awemes] Parsing video URLs...")
        aweme_id_list = []
        for video_url in config.DY_SPECIFIED_ID_LIST:
            try:
                video_info = parse_video_info_from_url(video_url)

                # Handling short links
                if video_info.url_type == "short":
                    utils.logger.info(f"[DouYinCrawler.get_specified_awemes] Resolving short link: {video_url}")
                    resolved_url = await self.dy_client.resolve_short_url(video_url)
                    if resolved_url:
                        # Extract video ID from parsed URL
                        video_info = parse_video_info_from_url(resolved_url)
                        utils.logger.info(f"[DouYinCrawler.get_specified_awemes] Short link resolved to aweme ID: {video_info.aweme_id}")
                    else:
                        utils.logger.error(f"[DouYinCrawler.get_specified_awemes] Failed to resolve short link: {video_url}")
                        continue

                aweme_id_list.append(video_info.aweme_id)
                utils.logger.info(f"[DouYinCrawler.get_specified_awemes] Parsed aweme ID: {video_info.aweme_id} from {video_url}")
            except ValueError as e:
                if managed.active():
                    raise DataFetchError("抖音目标链接无效") from e
                utils.logger.error(f"[DouYinCrawler.get_specified_awemes] Failed to parse video URL: {e}")
                continue

        semaphore = asyncio.Semaphore(config.MAX_CONCURRENCY_NUM)
        aweme_id_list = [key for key in aweme_id_list if not await content_intake.skip_detail('dy', key)]
        task_list = [self.get_aweme_detail(aweme_id=aweme_id, semaphore=semaphore) for aweme_id in aweme_id_list]
        aweme_details = await asyncio.gather(*task_list)
        for aweme_detail in aweme_details:
            if aweme_detail is not None:
                await douyin_store.update_douyin_aweme(aweme_item=aweme_detail)
                await self.download_media(aweme_item=aweme_detail)
        await self.batch_get_note_comments(aweme_id_list)

    async def get_aweme_detail(self, aweme_id: str, semaphore: asyncio.Semaphore) -> Any:
        """Get note detail"""
        async with semaphore:
            try:
                result = await self.dy_client.get_video_by_id(aweme_id)
                if managed.active() and (not result or str(result.get("aweme_id")) != str(aweme_id)):
                    raise DataFetchError("详情未返回目标作品")
                if managed.active():
                    result["_observation"] = lead_state.latest.get()
                # Sleep after fetching aweme detail
                await asyncio.sleep(config.CRAWLER_MAX_SLEEP_SEC)
                utils.logger.info(f"[DouYinCrawler.get_aweme_detail] Sleeping for {config.CRAWLER_MAX_SLEEP_SEC} seconds after fetching aweme {aweme_id}")
                return result
            except DataFetchError as ex:
                if managed.active():
                    raise
                utils.logger.error(f"[DouYinCrawler.get_aweme_detail] Get aweme detail error: {ex}")
                return None
            except KeyError as ex:
                if managed.active():
                    raise DataFetchError("作品详情缺少必要字段") from ex
                utils.logger.error(f"[DouYinCrawler.get_aweme_detail] have not fund note detail aweme_id:{aweme_id}, err: {ex}")
                return None

    async def batch_get_note_comments(self, aweme_list: List[str]) -> None:
        """
        Batch get note comments
        """
        if not config.ENABLE_GET_COMMENTS:
            utils.logger.info(f"[DouYinCrawler.batch_get_note_comments] Crawling comment mode is not enabled")
            return

        task_list: List[Task] = []
        semaphore = asyncio.Semaphore(config.MAX_CONCURRENCY_NUM)
        for aweme_id in aweme_list:
            if await content_intake.skip_detail('dy', aweme_id, count=False):
                continue
            task = asyncio.create_task(self.get_comments(aweme_id, semaphore), name=aweme_id)
            task_list.append(task)
        try:
            await asyncio.gather(*task_list)
        except BaseException:
            for task in task_list:
                task.cancel()
            await asyncio.gather(*task_list, return_exceptions=True)
            raise

    async def get_comments(self, aweme_id: str, semaphore: asyncio.Semaphore) -> None:
        async with semaphore:
            try:
                # Pass the list of keywords to the get_aweme_all_comments method
                # Use fixed crawling interval
                crawl_interval = config.CRAWLER_MAX_SLEEP_SEC
                await self.dy_client.get_aweme_all_comments(
                    aweme_id=aweme_id,
                    crawl_interval=crawl_interval,
                    is_fetch_sub_comments=config.ENABLE_GET_SUB_COMMENTS,
                    callback=douyin_store.batch_update_dy_aweme_comments,
                    max_count=config.CRAWLER_MAX_COMMENTS_COUNT_SINGLENOTES,
                )
                # Sleep after fetching comments
                await asyncio.sleep(crawl_interval)
                utils.logger.info(f"[DouYinCrawler.get_comments] Sleeping for {crawl_interval} seconds after fetching comments for aweme {aweme_id}")
                utils.logger.info(f"[DouYinCrawler.get_comments] aweme_id: {aweme_id} comments have all been obtained and filtered ...")
            except DataFetchError as e:
                if managed.active():
                    raise
                utils.logger.error(f"[DouYinCrawler.get_comments] aweme_id: {aweme_id} get comments failed, error: {e}")

    async def get_creators_and_videos(self) -> None:
        """
        Get the information and videos of the specified creator from URLs or IDs
        """
        utils.logger.info("[DouYinCrawler.get_creators_and_videos] Begin get douyin creators")
        utils.logger.info("[DouYinCrawler.get_creators_and_videos] Parsing creator URLs...")

        for creator_url in config.DY_CREATOR_ID_LIST:
            try:
                creator_info_parsed = parse_creator_info_from_url(creator_url)
                user_id = creator_info_parsed.sec_user_id
                utils.logger.info(f"[DouYinCrawler.get_creators_and_videos] Parsed sec_user_id: {user_id} from {creator_url}")
            except ValueError as e:
                if managed.active():
                    raise DataFetchError("抖音作者链接无效") from e
                utils.logger.error(f"[DouYinCrawler.get_creators_and_videos] Failed to parse creator URL: {e}")
                continue

            creator_info: Dict = await self.dy_client.get_user_info(user_id)
            if creator_info:
                await douyin_store.save_creator(user_id, creator=creator_info)

            # Get all video information of the creator
            all_video_list = await self.dy_client.get_all_user_aweme_posts(sec_user_id=user_id, callback=self.fetch_creator_video_detail)

            video_ids = [video_item.get("aweme_id") for video_item in all_video_list]
            if not managed.active():
                await self.batch_get_note_comments(video_ids)

    async def fetch_creator_video_detail(self, video_list: List[Dict]):
        """
        Concurrently obtain the specified post list and save the data
        """
        semaphore = asyncio.Semaphore(config.MAX_CONCURRENCY_NUM)
        if managed.active():
            ids = list(dict.fromkeys(str(item["aweme_id"]) for item in video_list if item.get("aweme_id")))
            withdrawn = {str(item.get("aweme_id")) for item in video_list if lead_state.explicit_withdrawal(item)}
            observation = lead_state.latest.get()
            history = await managed.detail_history(ids)
            cards = {str(item['aweme_id']): item for item in video_list if item.get('aweme_id')}
            for identity in ids:
                if identity in withdrawn:
                    await managed.save("dy", {"aweme_id": identity, "withdrawn": True, "_observation": observation})
                    continue
                if await managed.full("content"):
                    continue
                card = cards[identity]
                if await content_intake.skip_detail('dy', identity, card) or await managed.skip_detail("dy", history, identity):
                    continue
                detail = await self.get_aweme_detail(identity, semaphore)
                await douyin_store.update_douyin_aweme(aweme_item=detail)
                await self.download_media(aweme_item=detail)
            await self.batch_get_note_comments(ids)
            return
        task_list = [self.get_aweme_detail(post_item.get("aweme_id"), semaphore) for post_item in video_list]

        note_details = await asyncio.gather(*task_list)
        for aweme_item in note_details:
            if aweme_item is not None:
                await douyin_store.update_douyin_aweme(aweme_item=aweme_item)
                await self.download_media(aweme_item=aweme_item)

    async def create_douyin_client(self, httpx_proxy: Optional[str]) -> DouYinClient:
        """Create douyin client"""
        cookie_str, cookie_dict = await utils.convert_browser_context_cookies(
            self.browser_context,
            urls=self.cookie_urls,
        )  # type: ignore
        douyin_client = DouYinClient(
            proxy=httpx_proxy,
            headers={
                "User-Agent": await self.context_page.evaluate("() => navigator.userAgent"),
                "Cookie": cookie_str,
                "Host": "www.douyin.com",
                "Origin": "https://www.douyin.com/",
                "Referer": "https://www.douyin.com/",
                "Content-Type": "application/json;charset=UTF-8",
            },
            playwright_page=self.context_page,
            cookie_dict=cookie_dict,
            proxy_ip_pool=self.ip_proxy_pool,  # Pass proxy pool for automatic refresh
        )
        return douyin_client

    async def launch_browser(self, chromium, playwright_proxy, user_agent=None, headless=False):
        from tools.browser_environment import launch_browser
        return await launch_browser(chromium, playwright_proxy)

    async def launch_browser_with_cdp(self, playwright, playwright_proxy, user_agent=None, headless=False):
        return await self.launch_browser(playwright.chromium, playwright_proxy)

    async def close(self) -> None:
        """Close browser context"""
        # If you use CDP mode, special processing is required
        if self.cdp_manager:
            await self.cdp_manager.cleanup()
            self.cdp_manager = None
        else:
            await self.browser_context.close()
        utils.logger.info("[DouYinCrawler.close] Browser context closed ...")

    async def download_media(self, aweme_item: Dict) -> None:
        """下载静态图片或视频预览图。

        Args:
            aweme_item (Dict): 抖音作品详情
        """
        if not config.ENABLE_GET_MEDIA:
            return
        if managed.active():
            return await managed.pending_images(self._get_media_downloader)
        try:
            items = [i for i in douyin_media.build_media_items(aweme_item) if i.media_type == MediaType.IMAGE]
            if items:
                await self._get_media_downloader().download_all(items)
        except Exception as exc:
            if managed.active():
                raise
            # 媒体下载是旁路能力，解析异常/网络异常都不能中断爬取主流程
            utils.logger.error(f"[DouYinCrawler.download_media] 媒体下载异常: {exc}")

    def _get_media_downloader(self) -> MediaDownloader:
        """惰性创建媒体下载器，并同步最新的代理与 UA（代理池是就地刷新的）"""
        if self._media_downloader is None:
            self._media_downloader = MediaDownloader(
                platform="dy",
                request_guard=self.dy_client.request_guard if managed.active() else None,
                proxy=getattr(self.dy_client, "proxy", None),
                extra_headers=self._media_headers(),
            )
        else:
            self._media_downloader.update_credentials(
                proxy=getattr(self.dy_client, "proxy", None),
                extra_headers=self._media_headers(),
            )
        return self._media_downloader

    def _media_headers(self) -> Dict:
        """媒体请求头：平台 Referer（防盗链）+ UA。

        client.headers 里含 Cookie，不能整体透传到 CDN 请求上，因此只取 UA。
        """
        headers = {"Referer": "https://www.douyin.com/"}
        client_headers = getattr(self.dy_client, "headers", {}) or {}
        if client_headers.get("User-Agent"):
            headers["User-Agent"] = client_headers["User-Agent"]
        return headers
