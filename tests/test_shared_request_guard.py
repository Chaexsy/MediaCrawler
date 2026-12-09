"""No external network access. Verify bounded reads and manual risk handling."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from tools.request_guard import RequestGuard
from tools.platform_errors import PlatformAccessError, VerificationRequiredError
from tests.test_task_queue import repo, draft
from database import task_mapping as ctx
from api.services import account_risk


@pytest.mark.asyncio
@pytest.mark.parametrize("method,platform,url,expected", [
    ("GET", "dy", "https://example.test/read", 3),
    ("POST", "wb", "https://example.test/write", 1),
    ("POST", "xhs", "https://example.test/api/sns/web/v1/search/notes", 3),
])
async def test_retry_only_safe_reads(monkeypatch, method, platform, url, expected):
    guard = RequestGuard()
    guard.before_request = AsyncMock()
    wait = AsyncMock()
    monkeypatch.setattr("tools.request_guard.interruptible_wait", wait)
    response = httpx.Response(503, text="unavailable", request=httpx.Request(method, url))
    transport = MagicMock()
    sender = AsyncMock(return_value=response)
    transport.__aenter__ = AsyncMock(return_value=SimpleNamespace(request=sender))
    transport.__aexit__ = AsyncMock()
    result = await guard.send(SimpleNamespace(proxy=None, timeout=10), platform, method, url,
                              client_factory=lambda **kwargs: transport)
    assert result.status_code == 503
    assert sender.await_count == expected
    assert [c.args[0] for c in wait.await_args_list] == ([5, 15] if expected == 3 else [])


@pytest.mark.asyncio
async def test_403_fences_following_requests_and_preserves_raw_evidence(repo, monkeypatch):
    task = await draft(repo, platform="dy")
    await repo.action(task["task_id"], "start")
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    guard = RequestGuard()
    operation = AsyncMock(side_effect=PlatformAccessError("HTTP 403", status_code=403))
    for _ in range(2):
        with pytest.raises(PlatformAccessError):
            await guard.run(operation, MagicMock())
    operation.assert_awaited_once()
    current = await repo.get_task(task["task_id"])
    assert current["risk_blocked"] and current["status"] == "pausing"
    assert (await account_risk.events(repo, claim["account_id"]))[0]["state"] == "access_check"


@pytest.mark.asyncio
async def test_requests_are_serialized():
    guard = RequestGuard()
    started, release = asyncio.Event(), asyncio.Event()
    order = []
    async def first():
        order.append("first")
        started.set()
        await release.wait()
        return 1
    async def second():
        order.append("second")
        return 2
    a = asyncio.create_task(guard.run(first, MagicMock()))
    await started.wait()
    b = asyncio.create_task(guard.run(second, MagicMock()))
    await asyncio.sleep(0)
    assert order == ["first"]
    release.set()
    assert await asyncio.gather(a, b) == [1, 2]


@pytest.mark.asyncio
async def test_only_confirmed_original_response_resolves_challenge(repo, monkeypatch):
    from tools.request_guard import human_review
    task = await draft(repo)
    await repo.action(task["task_id"], "start")
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    event = await RequestGuard().record("verification", "人工验证", retain_session=True)
    calls = []
    class Panel:
        def __init__(self, page, check):
            self.check = check
        async def run(self, url, message):
            with pytest.raises(VerificationRequiredError):
                await self.check()
            assert (await repo.get_task(task["task_id"]))["risk_blocked"]
            return await self.check()
    monkeypatch.setattr("api.services.browser_verification.BrowserVerification", Panel)
    operation = AsyncMock(side_effect=[VerificationRequiredError("challenge"), {"items": []}])
    client = MagicMock(update_cookies=AsyncMock())
    assert await human_review(client, operation, event) == {"items": []}
    assert operation.await_count == 2
    assert client.update_cookies.await_count == 2
    assert not (await repo.get_task(task["task_id"]))["risk_blocked"]
