# -*- coding: utf-8 -*-
# Copyright (c) 2025 relakkes@gmail.com
#
# This file is part of MediaCrawler project.
# Repository: https://github.com/NanmiCoder/MediaCrawler/blob/main/media_platform/weibo/core.py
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

# -*- coding: utf-8 -*-
# @Author  : relakkes@gmail.com
# @Time    : 2023/12/23 15:41
# @Desc    : Weibo crawler main workflow code

import asyncio
import os
# import random  # Removed as we now use fixed config.CRAWLER_MAX_SLEEP_SEC intervals
from asyncio import Task
from typing import Dict, List, Optional, Tuple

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
from store import weibo as weibo_store
from tools import utils
from tools.account_identity import confirm_login
from tools.request_guard import guarded_navigation
from tools.cdp_browser import CDPBrowserManager
from var import crawler_type_var, source_keyword_var

from . import media as weibo_media
from .client import WeiboClient
from .exception import DataFetchError
from .field import SearchType
from .help import filter_search_result_card
from .login import WeiboLogin


class WeiboCrawler(AbstractCrawler):
    context_page: Page
    wb_client: WeiboClient
    browser_context: BrowserContext
    cdp_manager: Optional[CDPBrowserManager]

    def __init__(self):
        self.index_url = "https://www.weibo.com"
        self.mobile_index_url = "https://m.weibo.cn"
        self.cookie_urls = [self.mobile_index_url]
        self.user_agent = None
        self.mobile_user_agent = None
        self.cdp_manager = None
        self.ip_proxy_pool = None  # Proxy IP pool for automatic proxy refresh
        self._media_downloader: Optional[MediaDownloader] = None

    async def start(self):
        playwright_proxy_format, httpx_proxy_format = None, None
        if config.ENABLE_IP_PROXY:
            self.ip_proxy_pool = await create_ip_pool(config.IP_PROXY_POOL_COUNT, enable_validate_ip=True)
            ip_proxy_info: IpInfoModel = await self.ip_proxy_pool.get_proxy()
            playwright_proxy_format, httpx_proxy_format = utils.format_proxy_info(ip_proxy_info)

        async with async_playwright() as playwright:
            self.browser_context = await self.launch_browser(playwright.chromium, playwright_proxy_format, None, headless=False)

            self.context_page = await self.browser_context.new_page()
            self.user_agent = await self.context_page.evaluate("() => navigator.userAgent")
            await guarded_navigation(self.context_page, self.index_url, "wb")
            await asyncio.sleep(2)


            # Create a client to interact with the xiaohongshu website.
            self.wb_client = await self.create_weibo_client(httpx_proxy_format)
            if not await self.wb_client.pong():
                await managed.login_state(False)
                login_obj = WeiboLogin(
                    login_type=config.LOGIN_TYPE,
                    login_phone="",  # your phone number
                    browser_context=self.browser_context,
                    context_page=self.context_page,
                    cookie_str=config.COOKIES,
                )
                await login_obj.begin()

                # After successful login, redirect to mobile website and update mobile cookies
                utils.logger.info("[WeiboCrawler.start] redirect weibo mobile homepage and update cookies on mobile platform")
                await guarded_navigation(self.context_page, self.mobile_index_url, "wb")
                await asyncio.sleep(3)
                # Only get mobile cookies to avoid confusion between PC and mobile cookies
                await self.wb_client.update_cookies(
                    browser_context=self.browser_context,
                    urls=self.cookie_urls,
                )

                if managed.active() and not await self.wb_client.pong():
                    raise managed.BoundaryExit('awaiting_login')
            if await confirm_login("wb", self.wb_client, self.context_page):
                return
            await managed.pending_images(self._get_media_downloader)

            crawler_type_var.set(config.CRAWLER_TYPE)
            if config.CRAWLER_TYPE == "search":
                # Search for video and retrieve their comment information.
                await self.search()
            elif config.CRAWLER_TYPE == "detail":
                # Get the information and comments of the specified post
                await self.get_specified_notes()
            elif config.CRAWLER_TYPE == "creator":
                # Get creator's information and their notes and comments
                await self.get_creators_and_notes()
            if managed.active() and config.CRAWLER_TYPE in ("search", "creator"):
                await managed.refresh_existing("wb", self.wb_client.get_note_info_by_id, weibo_store.update_weibo_note)
            utils.logger.info("[WeiboCrawler.start] Weibo Crawler finished ...")

    async def search(self):
        """
        search weibo note with keywords
        :return:
        """
        utils.logger.info("[WeiboCrawler.search] Begin search weibo keywords")
        weibo_limit_count = 10  # weibo limit page fixed value
        if not managed.active() and config.CRAWLER_MAX_NOTES_COUNT < weibo_limit_count:
            config.CRAWLER_MAX_NOTES_COUNT = weibo_limit_count
        start_page = config.START_PAGE

        # Set the search type based on the configuration for weibo
        if config.WEIBO_SEARCH_TYPE == "default":
            search_type = SearchType.DEFAULT
        elif config.WEIBO_SEARCH_TYPE == "real_time":
            search_type = SearchType.REAL_TIME
        elif config.WEIBO_SEARCH_TYPE == "popular":
            search_type = SearchType.POPULAR
        elif config.WEIBO_SEARCH_TYPE == "video":
            search_type = SearchType.VIDEO
        else:
            utils.logger.error(f"[WeiboCrawler.search] Invalid WEIBO_SEARCH_TYPE: {config.WEIBO_SEARCH_TYPE}")
            return

        for keyword in config.KEYWORDS.split(","):
            source_keyword_var.set(keyword)
            utils.logger.info(f"[WeiboCrawler.search] Current search keyword: {keyword}")
            page = start_page if managed.active() else 1
            progress = managed.PageProgress()
            if (await managed.progress("search")).get("done"):
                continue
            while managed.active() or (page - start_page + 1) * weibo_limit_count <= config.CRAWLER_MAX_NOTES_COUNT:
                if page < start_page:
                    utils.logger.info(f"[WeiboCrawler.search] Skip page: {page}")
                    page += 1
                    continue
                utils.logger.info(f"[WeiboCrawler.search] search weibo keyword: {keyword}, page: {page}")
                search_res = await self.wb_client.get_note_by_keyword(keyword=keyword, page=page, search_type=search_type)
                if managed.active() and not isinstance(search_res.get("cards"), list):
                    raise DataFetchError("微博搜索响应缺少结果列表")
                note_id_list: List[str] = []
                note_list = filter_search_result_card(search_res.get("cards"))
                if managed.active() and not note_list:
                    await managed.checkpoint("search", page=page, done=True)
                    break
                if managed.active() and not any((item.get("mblog") or {}).get("id") for item in note_list):
                    raise DataFetchError("微博搜索结果缺少有效帖子 ID")
                progress.check((item.get("mblog") or {}).get("id") for item in note_list)
                # If full text fetching is enabled, batch get full text of posts
                metrics = managed.begin_page()
                note_id_list = await self.save_page(note_list)

                page += 1

                # Sleep after page navigation
                await asyncio.sleep(config.CRAWLER_MAX_SLEEP_SEC)
                utils.logger.info(f"[WeiboCrawler.search] Sleeping for {config.CRAWLER_MAX_SLEEP_SEC} seconds after page {page-1}")

                await self.batch_get_notes_comments(note_id_list)
                rotation_done = managed.active() and getattr(config, 'ROTATION_FIRST_PAGE_ONLY', False)
                await managed.checkpoint("search", page=page, completed_page=page-1, metrics=metrics, done=rotation_done)
                if rotation_done or await managed.full("content"):
                    break

    async def save_page(self, cards):
        ids = []
        observation = lead_state.latest.get()
        truncated = {str(post["id"]) for card in cards if (post := (card or {}).get("mblog")) and post.get("id")
                     and post.get("isLongText") and not post.get("longTextContent")}
        history = None
        if truncated and managed.active() and config.ENABLE_WEIBO_FULL_TEXT:
            history = await managed.detail_history(truncated)
        for card in cards:
            post = (card or {}).get("mblog") or {}
            if not post.get("id"):
                managed.count_page("unavailable")
                continue
            identity = str(post["id"])
            withdrawn = lead_state.explicit_withdrawal(post)
            if history and identity in truncated and not withdrawn and await content_intake.skip_detail('wb', identity, post):
                continue
            ids.append(post["id"])
            if history and identity in truncated and not withdrawn:
                if await managed.full("content") or await managed.skip_detail("wb", history, identity):
                    continue
            if managed.active():
                post["_observation"] = observation
            if not withdrawn:
                card, = await self.batch_get_notes_full_text([card])
            await weibo_store.update_weibo_note(card)
            await self.download_media(card["mblog"])
        return ids

    async def batch_get_notes_full_text(self, note_list: List[Dict]) -> List[Dict]:
        """Keep ordinary cards and embedded full text. Only truncated cards need a detail read."""
        if not config.ENABLE_WEIBO_FULL_TEXT:
            return note_list
        results = []
        for card in note_list:
            post = card.get("mblog") or {}
            if not post.get("isLongText") or not post.get("id"):
                results.append(card)
                continue
            full_text = post.get("longTextContent")
            if not full_text:
                detail = await self.wb_client.get_note_info_by_id(str(post["id"]))
                body = detail.get("mblog") or {}
                if managed.active():
                    post["_observation"] = lead_state.latest.get()
                    if lead_state.explicit_withdrawal(body):
                        results.append({**card, "mblog": {**post, "withdrawn": True}})
                        continue
                full_text = body.get("longTextContent") or body.get("text")
            if not full_text:
                raise DataFetchError("微博长文缺少正文")
            results.append({**card, "mblog": {**post, "text": full_text, "longTextContent": full_text}})
        return results

    async def get_specified_notes(self):
        """
        get specified notes info
        :return:
        """
        semaphore = asyncio.Semaphore(config.MAX_CONCURRENCY_NUM)
        ids = [key for key in config.WEIBO_SPECIFIED_ID_LIST if not await content_intake.skip_detail('wb', key)]
        task_list = [self.get_note_info_task(note_id=note_id, semaphore=semaphore) for note_id in ids]
        video_details = await asyncio.gather(*task_list)
        for note_item in video_details:
            if note_item:
                await weibo_store.update_weibo_note(note_item)
                mblog = note_item.get("mblog")
                if mblog:
                    await self.download_media(mblog)
        await self.batch_get_notes_comments(ids)

    async def get_note_info_task(self, note_id: str, semaphore: asyncio.Semaphore) -> Optional[Dict]:
        """
        Get note detail task
        :param note_id:
        :param semaphore:
        :return:
        """
        async with semaphore:
            try:
                result = await self.wb_client.get_note_info_by_id(note_id)
                if managed.active() and result.get("mblog"):
                    result["mblog"]["_observation"] = lead_state.latest.get()

                # Sleep after fetching note details
                await asyncio.sleep(config.CRAWLER_MAX_SLEEP_SEC)
                utils.logger.info(f"[WeiboCrawler.get_note_info_task] Sleeping for {config.CRAWLER_MAX_SLEEP_SEC} seconds after fetching note details {note_id}")

                return result
            except DataFetchError as ex:
                if managed.active():
                    raise
                utils.logger.error(f"[WeiboCrawler.get_note_info_task] Get note detail error: {ex}")
                return None
            except KeyError as ex:
                if managed.active():
                    raise DataFetchError("微博详情缺少必要字段") from ex
                utils.logger.error(f"[WeiboCrawler.get_note_info_task] have not fund note detail note_id:{note_id}, err: {ex}")
                return None

    async def batch_get_notes_comments(self, note_id_list: List[str]):
        """
        batch get notes comments
        :param note_id_list:
        :return:
        """
        if not config.ENABLE_GET_COMMENTS:
            utils.logger.info(f"[WeiboCrawler.batch_get_note_comments] Crawling comment mode is not enabled")
            return

        utils.logger.info(f"[WeiboCrawler.batch_get_notes_comments] note ids:{note_id_list}")
        semaphore = asyncio.Semaphore(config.MAX_CONCURRENCY_NUM)
        task_list: List[Task] = []
        for note_id in note_id_list:
            if await content_intake.skip_detail('wb', note_id, count=False):
                continue
            task = asyncio.create_task(self.get_note_comments(note_id, semaphore), name=note_id)
            task_list.append(task)
        await asyncio.gather(*task_list)

    async def get_note_comments(self, note_id: str, semaphore: asyncio.Semaphore):
        """
        get comment for note id
        :param note_id:
        :param semaphore:
        :return:
        """
        async with semaphore:
            try:
                utils.logger.info(f"[WeiboCrawler.get_note_comments] begin get note_id: {note_id} comments ...")

                # Sleep before fetching comments
                await asyncio.sleep(config.CRAWLER_MAX_SLEEP_SEC)
                utils.logger.info(f"[WeiboCrawler.get_note_comments] Sleeping for {config.CRAWLER_MAX_SLEEP_SEC} seconds before fetching comments for note {note_id}")

                await self.wb_client.get_note_all_comments(
                    note_id=note_id,
                    crawl_interval=config.CRAWLER_MAX_SLEEP_SEC,  # Use fixed interval instead of random
                    callback=weibo_store.batch_update_weibo_note_comments,
                    max_count=config.CRAWLER_MAX_COMMENTS_COUNT_SINGLENOTES,
                )
            except DataFetchError as ex:
                if managed.active():
                    raise
                utils.logger.error(f"[WeiboCrawler.get_note_comments] get note_id: {note_id} comment error: {ex}")
            except Exception as e:
                if managed.active():
                    raise
                utils.logger.error(f"[WeiboCrawler.get_note_comments] may be been blocked, err:{e}")

    async def download_media(self, mblog: Dict) -> None:
        """下载静态图片或视频预览图。

        :param mblog: 微博正文数据
        """
        if not config.ENABLE_GET_MEDIA:
            return
        if managed.active():
            return await managed.pending_images(self._get_media_downloader)
        try:
            items = [i for i in weibo_media.build_media_items(mblog) if i.media_type == MediaType.IMAGE]
            if items:
                await self._get_media_downloader().download_all(items)
        except Exception as exc:
            if managed.active():
                raise
            # 媒体下载是旁路能力，解析异常/网络异常都不能中断爬取主流程
            utils.logger.error(f"[WeiboCrawler.download_media] 媒体下载异常: {exc}")

    def _get_media_downloader(self) -> MediaDownloader:
        """惰性创建媒体下载器，并同步最新的代理与 UA（代理池是就地刷新的）"""
        if self._media_downloader is None:
            self._media_downloader = MediaDownloader(
                platform="wb",
                request_guard=self.wb_client.request_guard if managed.active() else None,
                proxy=getattr(self.wb_client, "proxy", None),
                extra_headers=self._media_headers(),
            )
        else:
            self._media_downloader.update_credentials(
                proxy=getattr(self.wb_client, "proxy", None),
                extra_headers=self._media_headers(),
            )
        return self._media_downloader

    def _media_headers(self) -> Dict:
        """媒体请求头：平台 Referer（防盗链）+ UA。

        client.headers 里含 Cookie，不能整体透传到 CDN 请求上，因此只取 UA。
        """
        headers = {"Referer": "https://weibo.com/"}
        client_headers = getattr(self.wb_client, "headers", {}) or {}
        if client_headers.get("User-Agent"):
            headers["User-Agent"] = client_headers["User-Agent"]
        return headers

    async def get_creators_and_notes(self) -> None:
        """
        Get creator's information and their notes and comments
        Returns:

        """
        utils.logger.info("[WeiboCrawler.get_creators_and_notes] Begin get weibo creators")
        for user_id in config.WEIBO_CREATOR_ID_LIST:
            createor_info_res: Dict = await self.wb_client.get_creator_info_by_id(creator_id=user_id)
            if createor_info_res:
                createor_info: Dict = createor_info_res.get("userInfo", {})
                utils.logger.info(f"[WeiboCrawler.get_creators_and_notes] creator info: {createor_info}")
                if not createor_info:
                    raise DataFetchError("Get creator info error")
                await weibo_store.save_creator(user_id, user_info=createor_info)

                # Create a wrapper callback to get full text before saving data
                async def save_notes_with_full_text(note_list: List[Dict]):
                    ids = await self.save_page(note_list)
                    if managed.active():
                        await self.batch_get_notes_comments(ids)

                # Get all note information of the creator
                all_notes_list = await self.wb_client.get_all_notes_by_creator_id(
                    creator_id=user_id,
                    container_id=f"107603{user_id}",
                    crawl_interval=0,
                    callback=save_notes_with_full_text,
                )

                note_ids = [note_item.get("mblog", {}).get("id") for note_item in all_notes_list if note_item.get("mblog", {}).get("id")]
                if not managed.active():
                    await self.batch_get_notes_comments(note_ids)

            else:
                if managed.active():
                    raise DataFetchError("微博未返回作者信息")
                utils.logger.error(f"[WeiboCrawler.get_creators_and_notes] get creator info error, creator_id:{user_id}")

    async def create_weibo_client(self, httpx_proxy: Optional[str]) -> WeiboClient:
        """Create xhs client"""
        utils.logger.info("[WeiboCrawler.create_weibo_client] Begin create weibo API client ...")
        cookie_str, cookie_dict = await utils.convert_browser_context_cookies(
            self.browser_context,
            urls=self.cookie_urls,
        )
        weibo_client_obj = WeiboClient(
            proxy=httpx_proxy,
            headers={
                "User-Agent": await self.context_page.evaluate("() => navigator.userAgent"),
                "Cookie": cookie_str,
                "Origin": "https://m.weibo.cn",
                "Referer": "https://m.weibo.cn",
                "Content-Type": "application/json;charset=UTF-8",
            },
            playwright_page=self.context_page,
            cookie_dict=cookie_dict,
            proxy_ip_pool=self.ip_proxy_pool,  # Pass proxy pool for automatic refresh
        )
        return weibo_client_obj

    async def launch_browser(self, chromium, playwright_proxy, user_agent=None, headless=False):
        from tools.browser_environment import launch_browser
        return await launch_browser(chromium, playwright_proxy)

    async def launch_browser_with_cdp(self, playwright, playwright_proxy, user_agent=None, headless=False):
        return await self.launch_browser(playwright.chromium, playwright_proxy)

    async def close(self):
        """Close browser context"""
        # Special handling if using CDP mode
        if self.cdp_manager:
            await self.cdp_manager.cleanup()
            self.cdp_manager = None
        else:
            await self.browser_context.close()
        utils.logger.info("[WeiboCrawler.close] Browser context closed ...")
