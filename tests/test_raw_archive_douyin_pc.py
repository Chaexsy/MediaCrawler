"""Offline runs exercise the real ECS queue, request ledger, archive and media pipeline."""
import base64
import json
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from api.services import account_lifecycle, douyin_pc, media_store
from api.services.douyin_bridge import PCClient, RemoteBrowser, login
from api.services.task_store import utcnow
from database import raw_archive, task_mapping as ctx, task_models as m
from douyin_pc.agent import clean_profile, profile_path
from douyin_pc.browser import Browser, business_reply, image
from douyin_pc.protocol import Channel, PCError, PC_DIR
from media_downloader import MediaDownloader
from tests.test_runs_media import Bucket, png
from tests.test_source_budgets import queue, start
from tests.test_task_queue import draft, repo


async def heartbeat(repo, age=0):
    async with repo.write() as db:
        await db.merge(m.RuntimeHeartbeat(instance='douyin-pc', role='douyin-pc',
            seen_at=utcnow() - timedelta(seconds=age), environment_json=json.dumps({
                'browser_ready': True, 'proxy_ready': True, 'busy': False})))


@pytest.mark.asyncio
async def test_offline_gates_claim_and_schedule_and_retains_checkpoint(repo, monkeypatch, tmp_path):
    monkeypatch.setenv(PC_DIR, str(tmp_path))
    job = await draft(repo, platform='dy', targets=['bird'], schedule_interval_minutes=5)
    tid = job['task_id']
    with pytest.raises(ValueError, match='本地 PC'):
        await repo.action(tid, 'start')
    with pytest.raises(ValueError, match='代理池'):
        await draft(repo, platform='dy', proxy_pool_id=str(uuid4()))
    await heartbeat(repo)
    await repo.action(tid, 'start')
    claim = await repo.claim_shard('ecs')
    monkeypatch.setenv('MEDIACRAWLER_LEASE', claim['lease_token'])
    await ctx.checkpoint('search', page=3, offset=30)
    await heartbeat(repo, 21)
    assert await repo.tick('ecs', 'worker', claim['lease_token']) == 'pause'
    await repo.finish(claim['lease_token'], 'interrupted')
    await heartbeat(repo)
    assert await repo.claim_shard('ecs') is None
    assert (await repo.get_task(tid))['status'] == 'paused'
    await repo.action(tid, 'resume')
    resumed = await repo.claim_shard('ecs')
    monkeypatch.setenv('MEDIACRAWLER_LEASE', resumed['lease_token'])
    assert (await ctx.progress('search'))['offset'] == 30
    await repo.finish(resumed['lease_token'], 'completed')
    async with repo.write() as db:
        (await db.get(m.CrawlerTask, tid)).next_run_at = utcnow() - timedelta(seconds=1)
    await heartbeat(repo, 21)
    for _ in range(2):
        assert not await repo.enqueue_scheduled()
    async with repo.sessions() as db:
        assert await db.scalar(select(func.count()).select_from(m.CrawlerEvent).where(
            m.CrawlerEvent.event_type == 'task_notice_pending')) == 2
        assert (await db.get(m.CrawlerTask, tid)).run_number == 1


@pytest.mark.asyncio
async def test_pc_search_image_and_archive(queue, monkeypatch, tmp_path):
    monkeypatch.setenv(PC_DIR, str(tmp_path))
    monkeypatch.setenv('MEDIACRAWLER_RAW_DIR', str(tmp_path / 'raw'))
    monkeypatch.setenv('CRAWLER_MEDIA_MIN_FREE_GIB', '0')
    monkeypatch.setattr('tools.request_guard.interruptible_wait', AsyncMock())
    bucket = Bucket()
    monkeypatch.setattr(media_store, 'client', lambda: bucket)
    await heartbeat(queue)
    tid, claim = await start(queue, monkeypatch, platform='dy', targets=['bird'], enable_media=True)
    preview = 'https://p.douyinpic.com/cover'
    movie = {'aweme_id': '1001', 'video': {'cover': preview, 'play_addr': 'https://p.douyinpic.com/a.mp4'}}
    response = dict(status_code=0, data=[{'aweme_info': movie}], has_more=0, nested={'access_token': 'private'})
    calls = []

    async def dispatch(op, **args):
        calls.append(op)
        if op == 'search':
            return business_reply(200, {'set-cookie': 'private'}, json.dumps(response).encode())
        assert op == 'image' and args['url'] == preview
        return dict(status=200, headers={'content-type': 'image/png'}, image=base64.b64encode(png('red')).decode())

    client = PCClient(RemoteBrowser(SimpleNamespace(call=dispatch)))
    result = await client.search_info_by_keyword('bird')
    raw = result['data'][0]['aweme_info']
    assert await ctx.save('dy', {'aweme_id': raw['aweme_id'], '_media_raw': raw})
    await media_store.drain(lambda: MediaDownloader('dy', request_guard=client.request_guard))
    assert calls == ['search', 'image'] and len(bucket.data) == 1
    assert (await queue.get_task(tid))['requests_used'] == 2
    async with queue.sessions() as db:
        archive = await db.scalar(select(raw_archive.RawResponse))
        payload, body = raw_archive.read_archive(archive)
        assert b'private' not in body and 'private' not in str(payload['headers'])
        assert (await db.get(ctx.TABLES['dy'][0], 1)).video_preview_key in bucket.data
    await queue.finish(claim['lease_token'], 'completed')
    await queue.action(tid, 'run')
    second = await queue.claim_shard('worker')
    monkeypatch.setenv('MEDIACRAWLER_LEASE', second['lease_token'])
    assert not await ctx.save('dy', {'aweme_id': raw['aweme_id'], '_media_raw': raw})
    await media_store.drain(lambda: MediaDownloader('dy', request_guard=client.request_guard))
    assert calls == ['search', 'image']


@pytest.mark.asyncio
async def test_pc_qr_render_and_cleanup(repo, monkeypatch, tmp_path):
    monkeypatch.setenv(PC_DIR, str(tmp_path))
    monkeypatch.setattr('tools.request_guard.interruptible_wait', AsyncMock())
    monkeypatch.setenv('MEDIACRAWLER_QR_CODE_PATH', str(tmp_path / 'qr.png'))
    await heartbeat(repo)
    job = await draft(repo, platform='dy', targets=['login'])
    await repo.action(job['task_id'], 'start')
    claim = await repo.claim_shard('worker')
    aid = claim['account_id']
    monkeypatch.setenv('MEDIACRAWLER_LEASE', claim['lease_token'])
    states = iter([{'status': 200, 'headers': {}}, {}, {'qr': base64.b64encode(png('black')).decode()},
                   {'login': True, 'nickname': '微光'}, {'ready': True}, {'status': 200, 'headers': {}},
                   {'login': True}])
    operations = []
    async def request(op, **args):
        operations.append(op)
        if args.get('qr'):
            assert (tmp_path / 'qr.png').is_file()
        if op == 'reopen':
            assert not (tmp_path / 'qr.png').exists()
        return next(states)
    await login(SimpleNamespace(request=request), aid, first_login=True)
    assert operations[-3:] == ['reopen', 'home', 'login_state']
    assert not (tmp_path / 'qr.png').exists()
    await repo.finish(claim['lease_token'], 'completed')
    await heartbeat(repo, 21)
    await account_lifecycle.request_cleanup(repo, aid, 'logout')
    assert not await account_lifecycle.process_cleanup(repo)
    async with repo.sessions() as db:
        account = await db.get(m.CrawlerAccount, aid)
        assert account.last_login_at and account.nickname == '微光' and account.cleanup_action == 'logout'
    profile = profile_path(tmp_path, aid)
    profile.mkdir(parents=True)
    clean_profile(tmp_path, aid, account.cleanup_id)
    assert not profile.exists()
    profile.mkdir()
    clean_profile(tmp_path, aid, account.cleanup_id)
    assert profile.exists()


@pytest.mark.asyncio
async def test_no_replay_no_arbitrary_target():
    socket = SimpleNamespace(send=AsyncMock(), recv=AsyncMock(side_effect=OSError))
    channel = Channel(socket)
    for _ in range(2):
        with pytest.raises(PCError):
            await channel.call('status')
    assert socket.send.await_count == 1
    with pytest.raises(PCError):
        await image('https://p.douyinpic.com/a.mp4')
    with pytest.raises(PCError):
        await Browser().read('short', {'url': 'https://example.com/'})
    with pytest.raises(PCError):
        await Browser().read('detail', {'params': {'cookie': 'invalid'}})
