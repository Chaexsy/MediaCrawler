"""Challenge launch metadata, delayed loading and native slider markup regressions."""
import asyncio
import base64
import json
import os
import tempfile
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from urllib.parse import parse_qs, quote, urlsplit

import pytest

from api.services import browser_verification as bridge
from database import task_mapping as ctx
from media_platform.xhs.client import XiaoHongShuClient
from media_platform.xhs.core import XiaoHongShuCrawler
from media_platform.xhs.exception import AuthenticationError, VerificationRequiredError
from media_platform.xhs.puzzle import PuzzleNotReady, XhsPuzzleAdapter
from tests.test_task_queue import repo
from tests.test_xhs_verification_automation import claimed
from tests.test_xhs_puzzle import rotation_images


def challenge(identity="private-challenge"):
    return VerificationRequiredError("HTTP 461", status_code=461, headers={
        "VerifyUuid": identity, "VerifyType": "101", "VerifyMsg": "runtime-only",
        "X-Biz": "web", "Cookie": "must-be-dropped",
    })


def test_status_preserves_only_runtime_challenge_fields_and_uses_platform_route():
    with pytest.raises(VerificationRequiredError) as caught:
        XiaoHongShuClient._check_access_status(471, challenge().verification_headers)
    error = caught.value
    url = error.verification_url("https://www.xiaohongshu.com/explore/example?xsec_token=runtime")
    parsed = urlsplit(url)
    assert parsed.path == "/web-login/captcha"
    assert parse_qs(parsed.query)["verifyUuid"] == ["private-challenge"]
    assert parse_qs(parsed.query)["verifyBiz"] == ["471"]
    assert "cookie" not in error.verification_headers
    assert "private-challenge" not in str(error)
    assert error.verification_url("https://untrusted.invalid/explore") is None
    error.verification_headers["resultpolicy"] = "400"
    assert error.verification_url("https://www.xiaohongshu.com/explore/example") is None
