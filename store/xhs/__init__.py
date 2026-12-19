# -*- coding: utf-8 -*-
# Copyright (c) 2025 relakkes@gmail.com
#
# This file is part of MediaCrawler project.
# Repository: https://github.com/NanmiCoder/MediaCrawler/blob/main/store/xhs/__init__.py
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
# @Time    : 2024/1/14 17:34
# @Desc    :
from typing import Dict, List
from urllib.parse import urlencode

import config
from config.regions import note_region, public_ip_location
from media_platform.xhs.media import extract_image_urls, extract_video_urls
from var import source_keyword_var
from tools.user_hash import anonymize_user_id

from ._store_impl import *


def _text_value(value) -> str:
    """Convert a location value from the XHS response to display text.

    XHS has returned the selected note location as a string in some response
    versions and as a POI object in others.  Only the human-readable place
    name is persisted.  Coordinates and IP-location fields are deliberately
    ignored.
    """
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict):
        for key in (
            "name",
            "title",
            "display_name",
            "displayName",
            "poi_name",
            "poiName",
            "address",
            "text",
            "location",
        ):
            text = _text_value(value.get(key))
            if text:
                return text
        return ""
    if isinstance(value, (list, tuple)):
        return "、".join(text for item in value if (text := _text_value(item)))
    return ""


def extract_note_location(note_item: Dict) -> str:
    """Read the public place label attached to this note."""
    for key in (
        "location",
        "note_location",
        "noteLocation",
        "poi_info",
        "poiInfo",
        "poi",
        "poi_name",
        "poiName",
        "place",
        "place_info",
        "placeInfo",
    ):
        location = _text_value(note_item.get(key))
        if location:
            return location
    for tag in note_item.get("tag_list") or note_item.get("tagList") or []:
        if isinstance(tag, dict) and tag.get("type") in ("location", "poi", "place"):
            location = _text_value(tag)
            if location:
                return location
    return ""


def _xhs_nickname(note_item: Dict, user_info: Dict) -> str:
    """Return the display nickname supplied with the public note payload."""
    for source in (user_info, note_item):
        for key in ("nickname", "nickName", "nick_name"):
            value = source.get(key)
            if isinstance(value, str) and value.strip():
                return value.strip()
    return ""


class XhsStoreFactory:
    STORES = {
        "csv": XhsCsvStoreImplement,
        "db": XhsDbStoreImplement,
        "postgres": XhsDbStoreImplement,
        "json": XhsJsonStoreImplement,
        "jsonl": XhsJsonlStoreImplement,
        "sqlite": XhsSqliteStoreImplement,
        "mongodb": XhsMongoStoreImplement,
        "excel": XhsExcelStoreImplement,
    }

    @staticmethod
    def create_store() -> AbstractStore:
        store_class = XhsStoreFactory.STORES.get(config.SAVE_DATA_OPTION)
        if not store_class:
            raise ValueError("[XhsStoreFactory.create_store] Invalid save option only supported csv or db or json or sqlite or mongodb or excel ...")
        return store_class()


async def update_xhs_note(note_item: Dict):
    """
    Update Xiaohongshu note
    Args:
        note_item:

    Returns:

    """
    note_id = note_item.get("note_id")
    user_info = note_item.get("user") or {}
    interact_info = note_item.get("interact_info", {})
    tag_list: List[Dict] = note_item.get("tag_list") or []

    video_url = ','.join(extract_video_urls(note_item))
    note_url = f"https://www.xiaohongshu.com/explore/{note_id}"
    if token := note_item.get("xsec_token"):
        query = urlencode({"xsec_token": token, "xsec_source": note_item.get("xsec_source") or "pc_search"})
        note_url += "?" + query

    local_db_item = {
        "note_id": note_item.get("note_id"),  # Note ID
        "type": note_item.get("type"),  # Note type
        "title": note_item.get("title") or note_item.get("desc", "")[:255],  # Note title
        "desc": note_item.get("desc", ""),  # Note description
        "video_url": video_url,  # Note video url
        "time": note_item.get("time"),  # Note publish time
        "last_update_time": note_item.get("last_update_time", 0),  # Note last update time
        "creator_hash": anonymize_user_id(user_info.get("user_id")),  # 创作者匿名哈希(不存原始 user_id)
        "nickname": _xhs_nickname(note_item, user_info),  # 小红书公开展示昵称
        "location": extract_note_location(note_item),  # 笔记发布时选择的地点
        "ip_location": public_ip_location(note_item),
        **note_region(note_item),
        "liked_count": interact_info.get("liked_count"),  # Like count
        "collected_count": interact_info.get("collected_count"),  # Collection count
        "comment_count": interact_info.get("comment_count"),  # Comment count
        "share_count": interact_info.get("share_count"),  # Share count
        "image_list": ','.join(extract_image_urls(note_item)),  # Image URLs; preserve raw media for downloading
        "tag_list": ','.join([tag.get('name', '') for tag in tag_list if tag.get('type') == 'topic']),  # Tags
        "last_modify_ts": utils.get_current_timestamp(),  # Last modification timestamp (Generated by MediaCrawler, mainly used to record the latest update time of a record in DB storage)
        "note_url": note_url,
        "source_keyword": source_keyword_var.get(),  # Search keyword
        "xsec_token": note_item.get("xsec_token"),  # xsec_token
    }
    utils.logger.info("[store.xhs.update_xhs_note] Saving note %s", note_id)
    from database.lead_state import stamp
    stamp(local_db_item, note_item)
    await XhsStoreFactory.create_store().store_content(local_db_item)


async def batch_update_xhs_note_comments(note_id: str, comments: List[Dict]):
    """
    Batch update Xiaohongshu note comments
    Args:
        note_id:
        comments:

    Returns:

    """
    if not comments:
        return
    for comment_item in comments:
        await update_xhs_note_comment(note_id, comment_item)


async def update_xhs_note_comment(note_id: str, comment_item: Dict):
    """
    Update Xiaohongshu note comment
    Args:
        note_id:
        comment_item:

    Returns:

    """
    user_info = comment_item.get("user_info") or comment_item.get("userInfo") or {}
    comment_id = comment_item.get("id")
    comment_pictures = [item.get("url_default", "") for item in comment_item.get("pictures", [])]
    target_comment = comment_item.get("target_comment", {})
    local_db_item = {
        "comment_id": comment_id,  # Comment ID
        "create_time": comment_item.get("create_time"),  # Comment time
        "note_id": note_id,  # Note ID
        "content": comment_item.get("content"),  # Comment content
        "creator_hash": anonymize_user_id(user_info.get("user_id")),  # 创作者匿名哈希(不存原始 user_id)
        "nickname": _xhs_nickname(comment_item, user_info),  # 小红书公开展示昵称
        "ip_location": public_ip_location(comment_item),
        "sub_comment_count": comment_item.get("sub_comment_count", 0),  # Sub-comment count
        "pictures": ",".join(comment_pictures),  # Comment pictures
        "parent_comment_id": target_comment.get("id", ""),  # Parent comment ID
        "last_modify_ts": utils.get_current_timestamp(),  # Last modification timestamp (Generated by MediaCrawler, mainly used to record the latest update time of a record in DB storage)
        "like_count": comment_item.get("like_count", 0),
    }
    utils.logger.info("[store.xhs.update_xhs_note_comment] Saving comment %s", comment_id)
    local_db_item.update(note_region(comment_item))
    await XhsStoreFactory.create_store().store_comment(local_db_item)


async def save_creator(user_id: str, creator: Dict):
    """
    Save Xiaohongshu creator
    Args:
        user_id:
        creator:

    Returns:

    """
    # 教学版：创作者个人资料(昵称/性别/头像/IP/粉丝数等)不再落库，防骚扰。
    return
