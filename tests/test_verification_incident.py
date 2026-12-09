"""Regression coverage for absent challenges and expired verification reentry."""
import asyncio
from datetime import timedelta
import os
import tempfile
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from api.services import browser_verification as bridge
from api.services.task_store import utcnow
from database import task_mapping as ctx
from media_platform.xhs.client import XiaoHongShuClient
from media_platform.xhs.core import XiaoHongShuCrawler
from media_platform.xhs.exception import VerificationRequiredError
from tests.test_task_queue import repo
from tests.test_xhs_verification_automation import claimed


@pytest.mark.asyncio
async def test_terminal_verification_blocks_waiting_and_later_requests(repo, monkeypatch):
    await claimed(repo, monkeypatch)
    client = XiaoHongShuClient(headers={}, playwright_page=MagicMock(), cookie_dict={})
    entered = asyncio.Event()
    finish = asyncio.Event()
    blocked = AsyncMock(side_effect=VerificationRequiredError('HTTP 461', status_code=461))
    later = AsyncMock(return_value={})

    async def recover(*args, **kwargs):
        entered.set()
        await finish.wait()
        raise bridge.VerificationClosed()

    client.verification_handler = AsyncMock(side_effect=recover)
    first = asyncio.create_task(client._recover_request(blocked, 'POST', '/feed', {}))
    await entered.wait()
    second = asyncio.create_task(client._recover_request(later, 'POST', '/feed', {}))
    await asyncio.sleep(0)
    finish.set()
    results = await asyncio.gather(first, second, return_exceptions=True)
    assert all(isinstance(result, bridge.VerificationClosed) for result in results)
    with pytest.raises(bridge.VerificationClosed):
        await client._recover_request(later, 'GET', '/share', {})
    blocked.assert_awaited_once()
    later.assert_not_awaited()
    client.verification_handler.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize('headers', [{'resultpolicy': '400'}, {'verifytype': '301'}, {'verifytype': '302'}])
async def test_explicit_restriction_opens_manual_session_without_navigation(repo, monkeypatch, headers):
    await claimed(repo, monkeypatch)
    crawler = XiaoHongShuCrawler()
    crawler.context_page = MagicMock()
    crawler.xhs_client = MagicMock()
    crawler.xhs_client.request_guard.record = AsyncMock(return_value="event")
    monkeypatch.delenv('MEDIACRAWLER_XHS_AUTO_VERIFY_ACCOUNTS', raising=False)
    session = MagicMock(run=AsyncMock(return_value={'items': []}))
    factory = MagicMock(return_value=session)
    monkeypatch.setattr(bridge, 'BrowserVerification', factory)
    await crawler.recover_request(AsyncMock(), 'POST', 'https://edith.xiaohongshu.com/api/sns/web/v1/feed', {},
        challenge=VerificationRequiredError('HTTP 461', status_code=461, headers=headers))
    assert factory.call_args.kwargs.get('auto_enabled', False) is False
    assert session.run.await_args.args[0] is None
    assert '账号通知' in session.run.await_args.args[1]


@pytest.mark.asyncio
@pytest.mark.parametrize('phase', ['awaiting_access', 'expired', 'closed'])
async def test_expired_event_stops_before_navigation_or_replay(repo, monkeypatch, phase):
    await claimed(repo, monkeypatch)
    deadline = (utcnow() - timedelta(seconds=1)).isoformat()
    await bridge.verification_state(phase, event_id='same-event', deadline=deadline,
        auto_deadline=deadline, attempts=0, auto_exhausted=True)
    page = MagicMock(goto=AsyncMock(), set_viewport_size=AsyncMock())
    checker = AsyncMock()
    session = bridge.BrowserVerification(page, checker, auto_enabled=True)
    with pytest.raises(bridge.VerificationClosed):
        await session.run('https://www.xiaohongshu.com')
    page.goto.assert_not_awaited()
    checker.assert_not_awaited()
    state = await ctx.progress('verification')
    assert state['event_id'] == 'same-event'
    assert state['deadline'] == deadline
    assert state['phase'] == 'expired'


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != 'posix', reason='ECS Unix sockets')
async def test_reconnect_uses_original_deadline_and_absent_page_does_not_probe(repo, monkeypatch):
    await claimed(repo, monkeypatch)
    deadline = (utcnow() + timedelta(seconds=0.7)).isoformat()
    await bridge.verification_state('awaiting_access', event_id='same-event', deadline=deadline,
        attempts=0, auto_exhausted=True)
    page = MagicMock(goto=AsyncMock(), set_viewport_size=AsyncMock())
    checker = AsyncMock(return_value={'items': []})
    solver = SimpleNamespace(signature=AsyncMock(return_value='absent'))
    with tempfile.TemporaryDirectory(prefix='incident-') as folder:
        monkeypatch.setenv('MEDIACRAWLER_TASK_QR_DIR', folder)
        session = bridge.BrowserVerification(page, checker, solver=solver, timeout=600)
        with pytest.raises(bridge.VerificationClosed):
            await asyncio.wait_for(session.run(None), 3)
    state = await ctx.progress('verification')
    assert state['deadline'] == deadline
    assert state['phase'] == 'expired'
    checker.assert_not_awaited()
    page.goto.assert_not_awaited()


@pytest.mark.asyncio
async def test_explicit_manual_reopen_renews_only_human_deadline(repo, monkeypatch):
    task, claim = await claimed(repo, monkeypatch)
    deadline = (utcnow() - timedelta(seconds=1)).isoformat()
    await bridge.verification_state('expired', event_id='same-event', attempts=2,
        deadline=deadline, auto_deadline=deadline, auto_exhausted=True)
    await repo.finish(claim['lease_token'], 'paused')
    task = await repo.reauthenticate(task['task_id'], claim['shard_id'], manual=True)
    state = task['shards'][0]['verification']
    assert state['deadline'] is None and state['human_takeover']
    assert state['event_id'] == 'same-event' and state['attempts'] == 2
    assert state['auto_deadline'] == deadline and state['auto_exhausted']
