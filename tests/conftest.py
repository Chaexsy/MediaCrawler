# -*- coding: utf-8 -*-
# Copyright (c) 2025 relakkes@gmail.com
#
# This file is part of MediaCrawler project.
# Repository: https://github.com/NanmiCoder/MediaCrawler/blob/main/tests/conftest.py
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

"""
Pytest configuration and shared fixtures
"""

import pytest
from unittest.mock import AsyncMock
import sys
from pathlib import Path

# Add project root to Python path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))


@pytest.fixture(autouse=True)
def isolate_response_archive_io(request, monkeypatch):
    """Existing adapter unit tests isolate archive I/O; raw archive tests exercise the real sink."""
    if request.path.name.startswith("test_raw_archive"):
        return
    from database import raw_archive
    for name in ("capture", "capture_http", "capture_playwright"):
        monkeypatch.setattr(raw_archive, name, AsyncMock())


@pytest.fixture(scope="session")
def project_root_path():
    """Return project root path"""
    return project_root


@pytest.fixture
def sample_xhs_note():
    """Sample Xiaohongshu note data for testing"""
    return {
        "note_id": "test_note_123",
        "type": "normal",
        "title": "Test Title",
        "desc": "This is a test description",
        "video_url": "",
        "time": 1700000000,
        "last_update_time": 1700000000,
        "user_id": "user_123",
        "nickname": "Test User",
        "avatar": "https://example.com/avatar.jpg",
        "liked_count": 100,
        "collected_count": 50,
        "comment_count": 25,
        "share_count": 10,
        "ip_location": "Shanghai",
        "image_list": "https://example.com/img1.jpg,https://example.com/img2.jpg",
        "tag_list": "test,programming,Python",
        "note_url": "https://www.xiaohongshu.com/explore/test_note_123",
        "source_keyword": "test keyword",
        "xsec_token": "test_token_123"
    }


@pytest.fixture
def sample_xhs_comment():
    """Sample Xiaohongshu comment data for testing"""
    return {
        "comment_id": "comment_123",
        "create_time": 1700000000,
        "ip_location": "Beijing",
        "note_id": "test_note_123",
        "content": "This is a test comment",
        "user_id": "user_456",
        "nickname": "Comment User",
        "avatar": "https://example.com/avatar2.jpg",
        "sub_comment_count": 5,
        "pictures": "",
        "parent_comment_id": 0,
        "like_count": 15
    }


@pytest.fixture
def sample_xhs_creator():
    """Sample Xiaohongshu creator data for testing"""
    return {
        "user_id": "creator_123",
        "nickname": "Creator Name",
        "gender": "Female",
        "avatar": "https://example.com/creator_avatar.jpg",
        "desc": "This is the creator bio",
        "ip_location": "Guangzhou",
        "follows": 500,
        "fans": 10000,
        "interaction": 50000,
        "tag_list": '{"profession": "Designer", "interest": "Photography"}'
    }


@pytest.fixture(autouse=True)
def isolate_request_pacing(request, monkeypatch):
    if request.path.name not in ("test_browser_accounts.py", "test_shared_request_guard.py"):
        monkeypatch.setattr("tools.request_guard.interruptible_wait", AsyncMock())


@pytest.fixture
def authorized_test_accounts():
    """Give the existing offline queue scenarios independent, explicitly scoped test grants."""
    from datetime import datetime
    import json
    from sqlalchemy import event
    from sqlalchemy.orm import Session
    from api.services.source_control import OPERATION_LABELS
    from database.task_models import CrawlerAccount, CrawlerSource

    def add_fixture_sources(session, *_):
        for account in list(session.new):
            if (not isinstance(account, CrawlerAccount) or account.source_id
                    or account.platform not in ("xhs", "dy", "wb")):
                continue
            account.source_id = account.account_id
            session.add(CrawlerSource(source_id=account.source_id, platform=account.platform,
                subject=account.account_id, application="offline", purpose="test", evidence="fixture",
                retention="fixture", display_scope="fixture", operations_json=json.dumps(list(OPERATION_LABELS)),
                expires_at=datetime(2099, 1, 1), enabled=True, daily_budget=10000))

    event.listen(Session, "before_flush", add_fixture_sources)
    try:
        yield
    finally:
        event.remove(Session, "before_flush", add_fixture_sources)
