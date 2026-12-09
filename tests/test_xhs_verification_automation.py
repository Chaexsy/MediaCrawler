"""Bounded puzzle attempts, exact request replay and account cooldown regressions."""
import asyncio
import base64
import json
import os
import tempfile
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import cv2
import httpx
import numpy as np
import pytest

from api.services import browser_verification as bridge
from api.services.task_store import utcnow
from database import task_mapping as ctx, task_models as m
from media_platform.xhs.client import XiaoHongShuClient
from media_platform.xhs.exception import VerificationRequiredError
from media_platform.xhs.puzzle import match_gap, PuzzleUnavailable, XhsPuzzleAdapter
from media_platform.xhs.request_guard import RequestGuard, AccountCoolingDown, AccountRateLimitExhausted
from tests.test_task_queue import repo, draft










async def claimed(repo, monkeypatch):
    task = await draft(repo, targets=['小鸟 捡'])
    await repo.action(task['task_id'], 'start')
    claim = await repo.claim_shard('test-worker')
    monkeypatch.setenv('MEDIACRAWLER_LEASE', claim['lease_token'])
    await ctx.checkpoint('search', page=17, search_id='same-search')
    return task, claim


@pytest.mark.asyncio
async def test_exact_request_replay_refreshes_signature_and_returns_data_once(repo, monkeypatch):
    await claimed(repo, monkeypatch)
    client = XiaoHongShuClient(headers={'Cookie': 'old'}, playwright_page=MagicMock(), cookie_dict={})
    client.request_guard.before_request = AsyncMock()
    client._refresh_proxy_if_expired = AsyncMock()
    client._pre_headers = AsyncMock(side_effect=[{'Cookie': 'old'}, {'Cookie': 'new'}])
    calls = []
    async def send(method, url, **kwargs):
        calls.append((method, url, kwargs))
        return httpx.Response(461 if len(calls) == 1 else 200,
            json={'success': True, 'data': {'items': [{'id': 'note'}]}}, request=httpx.Request(method, url))
    transport = MagicMock()
    transport.__aenter__ = AsyncMock(return_value=SimpleNamespace(request=send))
    transport.__aexit__ = AsyncMock()
    monkeypatch.setattr('media_platform.xhs.client.make_async_client', lambda **kwargs: transport)
    async def recover(operation, method, url, kwargs, *, challenge):
        assert challenge.status_code == 461
        return await operation()
    client.verification_handler = AsyncMock(side_effect=recover)
    result = await client.post('/api/sns/web/v1/search/notes', {'page': 17})
    assert result == {'items': [{'id': 'note'}]}
    assert len(calls) == 2
    assert calls[0][2]['data'] == calls[1][2]['data']
    assert calls[1][2]['headers']['Cookie'] == 'new'
    client.verification_handler.assert_awaited_once()
    assert (await ctx.progress('search'))['page'] == 17


@pytest.mark.parametrize('text', [
    '<!DOCTYPE html><html><title>安全验证</title></html>',
    '<html><iframe src="/captcha/check"></iframe></html>',
])
def test_http_200_challenge_shell_detected(text):
    with pytest.raises(VerificationRequiredError):
        XiaoHongShuClient.check_verification_html(text)
    XiaoHongShuClient.check_verification_html('{"desc":"安全验证"}')
    XiaoHongShuClient.check_verification_html('<html><p>安全验证介绍</p></html>')


@pytest.mark.asyncio
async def test_login_success_does_not_override_blocked_operation(repo, monkeypatch):
    task, _ = await claimed(repo, monkeypatch)
    check = AsyncMock(side_effect=VerificationRequiredError('blocked', status_code=461))
    session = bridge.BrowserVerification(MagicMock(), check)
    assert not await session.check()
    assert session.phase == 'awaiting_human'
    assert not session.finished.is_set()
    check.side_effect = None
    check.return_value = {'items': []}
    assert await session.check()
    assert session.result == {'items': []}
    assert (await ctx.progress('verification'))['phase'] == 'verified'
    assert (await repo.get_task(task['task_id']))['last_error'] is None


@pytest.mark.asyncio
async def test_pausing_verification_clears_active_prompt(repo, monkeypatch):
    task, claim = await claimed(repo, monkeypatch)
    await bridge.verification_state('awaiting_human', message='等待人工安全验证，请打开验证窗口')
    await repo.action(task['task_id'], 'pause')
    await repo.finish(claim['lease_token'], 'interrupted')
    current = await repo.get_task(task['task_id'])
    assert current['status'] == 'paused'
    assert current['shards'][0]['verification']['phase'] == 'closed'
    assert not current['shards'][0]['verification']['requested']
    assert '打开验证窗口' not in current['last_error']










@pytest.mark.asyncio
@pytest.mark.skipif(os.name != 'posix', reason='ECS Unix socket')
async def test_restart_preserves_exhausted_budget_and_detach_keeps_session(repo, monkeypatch):
    task, _ = await claimed(repo, monkeypatch)
    await bridge.verification_state('awaiting_human', event_id='old-event', attempts=2,
        auto_deadline=(utcnow()+timedelta(seconds=30)).isoformat(), auto_exhausted=True)
    page = MagicMock()
    page.set_viewport_size = page.goto = AsyncMock()
    solver = SimpleNamespace(signature=AsyncMock(return_value='same-image'), capture=AsyncMock())
    checker = AsyncMock(return_value={'items': []})
    with tempfile.TemporaryDirectory(prefix='verify-') as folder:
        monkeypatch.setenv('MEDIACRAWLER_TASK_QR_DIR', folder)
        session = bridge.BrowserVerification(page, checker, solver=solver, auto_enabled=True, timeout=5)
        running = asyncio.create_task(session.run('https://www.xiaohongshu.com'))
        try:
            async with asyncio.timeout(3):
                while session.phase not in ('awaiting_human', 'awaiting_access'):
                    await asyncio.sleep(0.01)
            owner = uuid4()
            await session.perform(bridge.BrowserCommand(session_id=session.session_id, controller_id=owner, action='attach'))
            await session.perform(bridge.BrowserCommand(session_id=session.session_id, controller_id=owner,
                control_version=session.control_version, action='detach'))
            await asyncio.sleep(0.6)
            assert not running.done()
            assert session.attempts == 2
            solver.capture.assert_not_awaited()
            session.check_requested.set()
            assert await asyncio.wait_for(running, 3) == {'items': []}
            assert (await ctx.progress('verification'))['event_id'] == 'old-event'
        finally:
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != 'posix', reason='ECS Unix socket')
async def test_manual_takeover_keeps_running_session_alive(repo, monkeypatch):
    await claimed(repo, monkeypatch)
    page = MagicMock(mouse=AsyncMock())
    page.set_viewport_size = page.goto = AsyncMock()
    entered = asyncio.Event()
    async def capture():
        entered.set()
        await asyncio.sleep(30)
    solver = SimpleNamespace(signature=AsyncMock(return_value='same-image'), capture=capture)
    with tempfile.TemporaryDirectory(prefix='verify-') as folder:
        monkeypatch.setenv('MEDIACRAWLER_TASK_QR_DIR', folder)
        session = bridge.BrowserVerification(page, AsyncMock(return_value={'items': []}), solver=solver, auto_enabled=True, timeout=5)
        running = asyncio.create_task(session.run('https://www.xiaohongshu.com'))
        try:
            async with asyncio.timeout(3):
                while session.phase not in ("awaiting_human", "awaiting_access"):
                    await asyncio.sleep(0.01)
            owner = uuid4()
            await session.perform(bridge.BrowserCommand(session_id=session.session_id, controller_id=owner, action='attach'))
            await session.perform(bridge.BrowserCommand(session_id=session.session_id, controller_id=owner,
                control_version=session.control_version, action='manual', sequence=1))
            await asyncio.sleep(0.6)
            assert not running.done()
            assert session.phase == 'awaiting_human'
            session.check_requested.set()
            assert await asyncio.wait_for(running, 3) == {'items': []}
        finally:
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)
