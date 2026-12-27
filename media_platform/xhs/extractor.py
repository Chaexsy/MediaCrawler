# -*- coding: utf-8 -*-
# Copyright (c) 2025 relakkes@gmail.com
#
# This file is part of MediaCrawler project.
# Repository: https://github.com/NanmiCoder/MediaCrawler/blob/main/media_platform/xhs/extractor.py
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

import json
import re
from typing import Dict, Optional

import humps
from parsel import Selector
from config.regions import public_ip_location


# The share page embeds JavaScript undefined among otherwise JSON values.
_JS_STRING_OR_UNDEFINED = re.compile(r'"(?:\\.|[^"\\])*"|\bundefined\b')


def extract_share_location(note_id: str, html: str) -> str:
    """Read the selected note's public POI from its mobile share page."""
    return extract_share_metadata(note_id, html).get("location", "")


def extract_share_metadata(note_id: str, html: str, *, include_match=False) -> Dict:
    """Read public location fields only from the matching share-page note."""
    if not html or "__INITIAL_STATE__" not in html:
        return {}
    unmatched = False
    for script in Selector(text=html, type="html").xpath("//script/text()").getall():
        assignment = re.match(r"\s*window\.__INITIAL_STATE__\s*=\s*", script)
        if not assignment:
            continue
        payload = script[assignment.end():]
        if "undefined" in payload:
            payload = _JS_STRING_OR_UNDEFINED.sub(
                lambda match: "null" if match[0] == "undefined" else match[0], payload
            )
        try:
            state, _ = json.JSONDecoder().raw_decode(payload)
            note = state["noteData"]["data"]["noteData"]
            if not isinstance(note, dict):
                continue
            if note.get('noteId'):
                unmatched = True
            if note["noteId"] == note_id:
                result = {"_matched_note": True} if include_match else {}
                poi = note.get("poi") or {}
                label = poi.get("name") if isinstance(poi, dict) else ""
                if isinstance(label, str) and label.strip():
                    result["location"] = label.strip()
                if region := public_ip_location(note):
                    result["ip_location"] = region
                return result
        except (ValueError, KeyError, TypeError, RecursionError):
            continue
    return {"_matched_note": False} if unmatched and include_match else {}


class XiaoHongShuExtractor:
    def __init__(self):
        pass

    def extract_note_detail_from_html(self, note_id: str, html: str) -> Optional[Dict]:
        """Extract note details from HTML

        Args:
            html (str): HTML string

        Returns:
            Dict: Note details dictionary
        """
        if "noteDetailMap" not in html:
            # Either a CAPTCHA appeared or the note doesn't exist
            return None

        state = re.findall(r"window.__INITIAL_STATE__=({.*})</script>", html)[
            0
        ].replace("undefined", '""')
        if state != "{}":
            note_dict = humps.decamelize(json.loads(state))
            return note_dict["note"]["note_detail_map"][note_id]["note"]
        return None

    def extract_creator_info_from_html(self, html: str) -> Optional[Dict]:
        """Extract user information from HTML

        Args:
            html (str): HTML string

        Returns:
            Dict: User information dictionary
        """
        match = re.search(
            r"<script>window.__INITIAL_STATE__=(.+)<\/script>", html, re.M
        )
        if match is None:
            return None
        info = json.loads(match.group(1).replace(":undefined", ":null"), strict=False)
        if info is None:
            return None
        return info.get("user").get("userPageData")
