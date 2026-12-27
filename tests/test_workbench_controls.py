"""User-facing scheduling, edits, final summaries and the Windows manager handshake."""
import asyncio
import json
import os
import time
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select

import config
from api.main import app
from api.routers.workers import PCControlRequest
from api.schemas.tasks import KeywordPreview, ScheduleAction, TaskUpdateRequest
from api.services import collection_diagnostics, douyin_pc, task_schedule, task_store
from api.services.task_service import TaskService
from database import task_mapping as ctx, task_models as m
from deploy.ecs.merge_parrot import filters, PAIRS
from douyin_pc.manager import Manager
from douyin_pc.protocol import PC_DIR, PCError
from tests.test_task_queue import draft, repo
from tools.request_guard import RequestGuard


@pytest.mark.parametrize('start,end,expected', [
    (0, 30, 150), (0, 90, 210), (0, 270, 390), (360, 420, 720), (720, 1410, 1530),
])
def test_beijing_slots_and_cooldown(start, end, expected):
    anchor = datetime(2026, 12, 23)
    task = m.CrawlerTask(schedule_times_json='["08:00","10:00","14:00","20:00"]',
                         min_interval_minutes=120, schedule_enabled=True, risk_event_ids_json='[]',
                         started_at=anchor + timedelta(minutes=start))
    task_schedule.plan(task, task.started_at, running=True)
    assert task.next_run_at is None
    task_schedule.after_completion(task, anchor + timedelta(minutes=end))
    assert task.next_run_at == anchor + timedelta(minutes=expected)


@pytest.mark.asyncio
async def test_daily_enable_restart_merge_and_schedule_only_edit(repo, monkeypatch):
    now = datetime(2026, 12, 22, 23, 59)
    monkeypatch.setattr(task_store, 'utcnow', lambda: now)
    task = await draft(repo, targets=['鹦鹉'], schedule_times=['14:00', '08:00', '10:00'], min_interval_minutes=120)
    tid = task['task_id']
    assert not task['next_run_at'] and not await repo.enqueue_scheduled()
    request = ScheduleAction(enabled=True, expected_fingerprint=task['config_fingerprint'])
    enabled = await repo.set_schedule(tid, request)
    assert enabled['next_run_at'] == '2026-12-23T00:00:00+00:00'
    now += timedelta(minutes=1)
    assert sum(await asyncio.gather(repo.enqueue_scheduled(), repo.enqueue_scheduled()), []) == [tid]
    claim = await repo.claim_shard('one')
    now += timedelta(minutes=90)
    await repo.finish(claim['lease_token'], 'completed')
    first = await repo.get_task(tid)
    assert first['next_run_at'] == '2026-12-23T03:30:00+00:00'
    with pytest.raises(ValueError, match='最小运行间隔'):
        await repo.action(tid, 'run')
    other = task_store.TaskRepository(repo.engine)
    now += timedelta(days=3)
    assert await other.enqueue_scheduled() == [tid]
    assert not await repo.enqueue_scheduled()
    claim = await other.claim_shard('second')
    monkeypatch.setenv('MEDIACRAWLER_LEASE', claim['lease_token'])
    await ctx.checkpoint('search', page=8)
    await repo.action(tid, 'pause')
    await repo.finish(claim['lease_token'], 'interrupted')
    updated = await TaskService(repo).update(tid, TaskUpdateRequest(
        platform='xhs', name=task['name'], targets=task['targets'], account_ids=task['account_ids'],
        expected_fingerprint=task['config_fingerprint'], schedule_times=['15:00']))
    assert updated['status'] == 'paused' and updated['run_number'] == 2 and not updated['schedule_enabled']
    assert updated['shards'][0]['current_page'] == 8 and updated['shards'][0]['shard_id'] == claim['shard_id']


@pytest.mark.asyncio
@pytest.mark.skipif(os.getenv('MEDIACRAWLER_RUN_MYSQL_QA') != '1', reason='requires isolated MySQL')
async def test_mysql_daily_schedule_and_completion_are_atomic(authorized_test_accounts, monkeypatch):
    first, second = task_store.TaskRepository(), task_store.TaskRepository()
    assert not first.sqlite and not second.sqlite
    now = datetime(2026, 12, 22, 23, 59)
    monkeypatch.setattr(task_store, 'utcnow', lambda: now)
    try:
        task = await draft(first, targets=['每日调度'], schedule_times=['08:00', '10:00'], min_interval_minutes=120)
        tid = task['task_id']
        await first.set_schedule(tid, ScheduleAction(enabled=True, expected_fingerprint=task['config_fingerprint']))
        now += timedelta(minutes=1)
        repos = (first, second)
        results = await asyncio.gather(*(repo.enqueue_scheduled() for repo in repos))
        assert sum(tid in result for result in results) == 1
        claims = await asyncio.gather(first.claim_shard('daily-one'), second.claim_shard('daily-two'))
        claim, = [value for value in claims if value]
        assert claim['task_id'] == tid
        now += timedelta(minutes=90)
        await asyncio.gather(*(repo.finish(claim['lease_token'], 'completed') for repo in repos))
        summary, = (await collection_diagnostics.usage_history(first, tid))['items']
        assert summary['elapsed_seconds'] == 5400
        assert summary['next_run_at'] == '2026-12-23T03:30:00+00:00'
        assert len([line for line in await first.logs(tid) if '轮采集完成' in line['message']]) == 1
        await first.action(tid, 'stop')
    finally:
        await asyncio.gather(first.close(), second.close())


def test_preview_exact_duplicates_and_rotation_validation():
    groups = filters()['keyword_groups']
    pairs = [[i, i + 1] for i in range(1, 15, 2)]
    plan = KeywordPreview(keyword_groups=groups, rotation_groups=pairs).preview()
    assert len(plan['regular']) == 32 and plan['rotation_pairs'] == PAIRS
    double = [*groups, groups[0]]
    assert KeywordPreview(keyword_groups=double).preview()['duplicate_groups'] == [1, 47]
    for rows in ([[1]], [[1, 1]], [[1, 2]], [[0, 2]]):
        with pytest.raises(ValueError):
            KeywordPreview(keyword_groups=double, rotation_groups=rows).preview()


@pytest.mark.asyncio
async def test_keyword_revision_cancel_and_preserve_history(repo, monkeypatch):
    task = await draft(repo, targets=['保留', '移除'])
    tid = task['task_id']
    await repo.action(tid, 'start')
    claim = await repo.claim_shard('one')
    monkeypatch.setenv('MEDIACRAWLER_LEASE', claim['lease_token'])
    assert await ctx.save('xhs', {'note_id': 'kept'})
    await ctx.checkpoint('search', page=6)
    await repo.action(tid, 'pause')
    await repo.finish(claim['lease_token'], 'interrupted')

    async def edit(current, terms):
        return await TaskService(repo).update(tid, TaskUpdateRequest(
            platform='xhs', name=task['name'], targets=terms, account_ids=task['account_ids'],
            rotation_groups=[], expected_fingerprint=current['config_fingerprint']))

    pending = await edit(task, ['保留', '新增'])
    assert pending['pending_keywords']['queries'] == ['保留', '新增']
    assert pending['shards'][0]['current_page'] == 6 and pending['targets'] == task['targets']
    cancelled = await edit(pending, task['targets'])
    assert not cancelled['pending_keywords']
    await edit(cancelled, ['保留', '新增'])
    await repo.action(tid, 'resume')
    same = await repo.claim_shard('two')
    assert same['current_page'] == 6
    await repo.finish(same['lease_token'], 'completed')
    old = await repo.claim_shard('two')
    assert old['target'] == '移除'
    await repo.finish(old['lease_token'], 'completed')
    fresh = await repo.action(tid, 'run')
    assert not fresh['pending_keywords'] and [s['target'] for s in fresh['shards']] == ['保留', '新增']
    assert fresh['shards'][0]['shard_id'] == claim['shard_id'] and fresh['stored_content_count'] == 1
    async with repo.sessions() as db:
        assert (await db.get(m.CrawlerTaskShard, old['shard_id'])).status == 'retired'
        assert await db.scalar(select(m.CrawlerCheckpoint).where(m.CrawlerCheckpoint.boundary == 'detail'))


@pytest.mark.asyncio
async def test_run_summary_is_unique_and_excludes_manual_pause(repo, monkeypatch):
    task = await draft(repo, targets=['鹦鹉'])
    tid = task['task_id']
    await repo.action(tid, 'start')
    claim = await repo.claim_shard('one')
    monkeypatch.setenv('MEDIACRAWLER_LEASE', claim['lease_token'])
    await RequestGuard().before_request('xhs', 'search')
    assert await ctx.save('xhs', {'note_id': 'post'})
    assert not await ctx.save('xhs', {'note_id': 'post'})
    assert await ctx.save('xhs', {'note_id': 'post', 'comment_id': 'reply'}, True)
    async with repo.write() as db:
        row = await db.get(m.CrawlerTask, tid)
        for _ in range(2):
            await collection_diagnostics.record_incident(db, row, 'verification', 'same', '验证')
    await repo.action(tid, 'pause')
    await repo.finish(claim['lease_token'], 'interrupted', '手动暂停')
    await repo.action(tid, 'resume')
    claim = await repo.claim_shard('two')
    await repo.finish(claim['lease_token'], 'failed', '网络中断')
    await repo.action(tid, 'retry')
    claim = await repo.claim_shard('three')
    await repo.finish(claim['lease_token'], 'completed')
    await repo.action(tid, 'run')
    run, = (await collection_diagnostics.usage_history(repo, tid))['items']
    for key in ('exception_count', 'verification_count', 'new_comment_count', 'duplicate_count',
                'keyword_count', 'search_count', 'requests_used', 'new_content_count'):
        assert run[key] == 1, key
    assert len([line for line in await repo.logs(tid) if '轮采集完成' in line['message']]) == 1
    assert len((await collection_diagnostics.task_usage(repo, tid, 1))['exceptions']) == 1


@pytest.mark.asyncio
async def test_pc_stop_fences_claim_and_waits_for_lease(repo, monkeypatch, tmp_path):
    monkeypatch.setenv(PC_DIR, str(tmp_path))
    version = str(uuid4())
    info = dict(version=version, process_id=45, desired_running=True, proxy_ready=True, browser_ready=True)
    async with repo.write() as db:
        db.add(m.RuntimeHeartbeat(instance='douyin-pc', role='douyin-pc', environment_json=json.dumps(info)))
    task = await draft(repo, platform='dy', schedule_interval_minutes=5)
    tid = task['task_id']
    await repo.action(tid, 'start')
    claim = await repo.claim_shard('ecs')
    command = PCControlRequest(action='stop', expected_version=version, request_id=uuid4(), affected_task_ids=[tid])
    assert await douyin_pc.control(repo, command) == await douyin_pc.control(repo, command)
    await douyin_pc.dispatch_control(repo, info)
    assert (await repo.get_task(tid))['status'] == 'pausing'
    await repo.finish(claim['lease_token'], 'interrupted')
    assert not await repo.claim_shard('ecs')
    with pytest.raises(ValueError):
        await repo.action(tid, 'resume')
    await douyin_pc.dispatch_control(repo, dict(info, last_request=str(command.request_id), process_id=None))
    async with repo.sessions() as db:
        assert (await db.get(m.PCControl, str(command.request_id))).status == 'done'
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as api:
        assert (await api.post('/api/workers/douyin-pc/control', json=command.model_dump(mode='json'))).status_code == 403


@pytest.mark.asyncio
async def test_pc_persistent_stop_stale_and_replayed_commands(tmp_path):
    (tmp_path / 'device.key').write_bytes(os.urandom(32))
    manager = Manager(tmp_path)
    args = dict(request_id=str(uuid4()), expected_version=manager.version, expires_at=time.time() + 90)
    await manager.control(action='stop', **args)
    manager = Manager(tmp_path)
    await manager.reconcile()
    assert not manager.running and not manager.state['running']
    assert (await manager.control(action='stop', **args))['accepted']
    with pytest.raises(PCError):
        await manager.control(action='start', **args)
    with pytest.raises(PCError):
        await manager.control(action='start', expected_version=manager.version, request_id=str(uuid4()), expires_at=0)


@pytest.mark.asyncio
@pytest.mark.parametrize('platform', ['dy', 'wb'])
async def test_rotation_one_page_only(repo, monkeypatch, platform):
    from media_platform.douyin import core as dy
    from media_platform.weibo import core as wb
    groups = [{'operator': 'all', 'terms': [term]} for term in ('常规', '第一', '第二')]
    task = await draft(repo, platform=platform, filters={'keyword_groups': groups}, rotation_groups=[[2, 3]], start_page=3)
    await repo.action(task['task_id'], 'start')
    claim = await repo.claim_shard('ecs')
    assert claim['target'] == '第一'
    monkeypatch.setenv('MEDIACRAWLER_LEASE', claim['lease_token'])
    for key, value in dict(KEYWORDS='第一', START_PAGE=3, ROTATION_FIRST_PAGE_ONLY=True, CRAWLER_MAX_SLEEP_SEC=0,
                           WEIBO_SEARCH_TYPE='default', PUBLISH_TIME_TYPE=0).items():
        monkeypatch.setattr(config, key, value, raising=False)
    if platform == 'dy':
        mock = AsyncMock(return_value={'status_code': 0, 'has_more': 1, 'data': [{'aweme_info': {'aweme_id': '123'}}]})
        monkeypatch.setattr(dy.douyin_store, 'update_douyin_aweme', AsyncMock())
        await dy.DouYinCrawler.search(SimpleNamespace(dy_client=SimpleNamespace(search_info_by_keyword=mock),
                                                     download_media=AsyncMock(), batch_get_note_comments=AsyncMock()))
    else:
        mock = AsyncMock(return_value={'cards': []})
        monkeypatch.setattr(wb, 'filter_search_result_card', lambda _: [{'mblog': {'id': '123'}}])
        await wb.WeiboCrawler.search(SimpleNamespace(wb_client=SimpleNamespace(get_note_by_keyword=mock),
                                                  save_page=AsyncMock(return_value=['123']), batch_get_notes_comments=AsyncMock()))
    assert mock.await_count == 1 and (await ctx.progress('search'))['done']
