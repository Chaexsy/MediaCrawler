import asyncio
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import httpx
from sqlalchemy import func, select

from api.services import account_lifecycle, bird_governance, bird_model, intake_review, model_usage
from api.services.collection_diagnostics import task_usage, usage_history
from api.services.task_service import TaskService
from api.services.task_store import utcnow
from api.main import app
from database import content_intake as intake, task_mapping as ctx, task_models as m
from tests.test_request_controls import start
from tests.test_task_queue import repo
from tests.test_task_unlimited import edit_request
from tools.request_guard import RequestGuard


@pytest.mark.asyncio
async def test_metadata_breaker_and_personal_reset(repo, monkeypatch):
    tid, shard = await start(repo, monkeypatch, request_interval=2, enable_metadata=True)
    for index in range(224):
        if await ctx.allow_metadata({}, True):
            await RequestGuard().before_request('xhs', 'metadata')
            await ctx.metadata_result(matched=False, new_place=False, new_ip=False)
    usage = await task_usage(repo, tid, None)
    row, = usage['items']
    assert row['unmatched'] == row['attempts'] == 20 and row['skipped'] == 204
    async with repo.write() as db:
        assert await db.scalar(select(func.count()).select_from(m.CrawlerEvent).where(
            m.CrawlerEvent.event_type == 'metadata_paused')) == 1
        account = await db.get(m.CrawlerAccount, shard['account_id'])
        account.risk_state = 'restricted'
    updated = await account_lifecycle.reset_metadata(repo, shard['account_id'])
    assert updated['metadata_misses'] == 0 and updated['risk_state'] == 'restricted'
    for failure in ('network', 'parse'):
        await ctx.metadata_result(matched=False, new_place=False, new_ip=False, failure=failure)
    await ctx.metadata_result(matched=True, new_place=False, new_ip=True)
    async with repo.sessions() as db:
        assert (await db.get(m.CrawlerSource, account.source_id)).metadata_misses == 3
    await ctx.metadata_result(matched=True, new_place=True, new_ip=False)
    async with repo.sessions() as db:
        assert (await db.get(m.CrawlerSource, account.source_id)).metadata_misses == 0


@pytest.mark.asyncio
async def test_policy_edit_keeps_shards_and_request_clock(repo, monkeypatch):
    tid, shard = await start(repo, monkeypatch)
    await ctx.checkpoint('search', page=9)
    await RequestGuard().before_request('xhs', 'search')
    await repo.action(tid, 'pause')
    await repo.finish(shard['lease_token'], 'paused')
    before = await repo.get_task(tid)
    patch = dict(expected_fingerprint=before['config_fingerprint'], request_interval=2,
                 enable_metadata=False, exclude_irrelevant=True)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        response = await client.patch(f'/api/tasks/{tid}', json=patch)
        assert response.status_code == 200
        assert (await client.patch(f'/api/tasks/{tid}', json=patch)).status_code == 409
        assert (await client.patch(f'/api/tasks/{tid}', json={**patch, 'request_interval': 1})).status_code == 422
    after = await repo.get_task(tid)
    assert after['effective_request_interval'] == 2
    for key in ('shards', 'current_page', 'requests_used', 'run_number', 'checkpoint_version', 'status'):
        assert before[key] == after[key]
    request = edit_request(after).model_dump(exclude={'request_interval', 'exclude_irrelevant', 'enable_metadata'})
    from api.schemas.tasks import TaskUpdateRequest
    saved = await TaskService(repo).update(tid, TaskUpdateRequest(**request))
    assert saved['storage'] == after['storage']
    await repo.action(tid, 'resume')
    claim = await repo.claim_shard('restart')
    monkeypatch.setenv('MEDIACRAWLER_LEASE', claim['lease_token'])
    assert not await ctx.allow_metadata({}, True)
    with pytest.raises(ctx.BoundaryExit):
        await RequestGuard().before_request('xhs', 'metadata')
    delay = AsyncMock()
    monkeypatch.setattr('tools.request_guard.interruptible_wait', delay)
    await RequestGuard().before_request('xhs', 'detail')
    assert 0 < delay.await_args.args[0] <= 2
    assert (await repo.get_task(tid))['requests_used'] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize('platform,field,body', [('xhs', 'note_id', 'desc'), ('dy', 'aweme_id', 'desc'), ('wb', 'note_id', 'content')])
async def test_archive_before_filter_and_invalidate(repo, monkeypatch, platform, field, body):
    tid, shard = await start(repo, monkeypatch, platform=platform, exclude_irrelevant=True, enable_media=True)
    model = ctx.TABLES[platform][0]
    post = {field: 'bird', 'title': '公开课', body: '今天开了一堂鸟类科普公开课，分享绘本故事。', 'last_update_time': 91}
    media = {'xhs': 'image_list', 'dy': 'images', 'wb': 'pics'}[platform]
    host = {'xhs': 'img.xhscdn.com', 'dy': 'p.douyinpic.com', 'wb': 'wx1.sinaimg.cn'}[platform]
    assert not await ctx.save(platform, {**post, '_media_raw': {**post, media: [{'url': f'https://{host}/1'}]}})
    assert not await ctx.admitted('bird')
    assert await intake.skip_detail(platform, 'bird', post)
    async with repo.sessions() as db:
        archived = await db.scalar(select(model))
        assert getattr(archived, body) == post[body] and archived.bird_category == '其他无关'
        assert not archived.bird_review and archived.media_status == 'pending'
        assert (await db.scalar(select(m.CrawlerMediaJob))).result_id == archived.id
        for table in (m.CrawlerTaskContentMap, m.CrawlerTaskCommentMap):
            assert not await db.scalar(select(func.count()).select_from(table))
        marker = await db.scalar(select(intake.Marker))
        assert marker.expires_at - marker.decided_at == timedelta(days=7)
    await repo.finish(shard['lease_token'], 'completed')
    await repo.action(tid, 'run')
    claim = await repo.claim_shard('worker')
    monkeypatch.setenv('MEDIACRAWLER_LEASE', claim['lease_token'])
    assert await intake.skip_detail(platform, 'bird', post)
    async with repo.sessions() as db:
        assert (await db.scalar(select(intake.Marker))).expires_at == marker.expires_at
    for change in ({'title': '新标题'}, {'last_update_time': 92}):
        assert not await intake.skip_detail(platform, 'bird', {**post, **change})
        assert not await ctx.save(platform, post)
    for field_name, value in [('revision', -1), ('expires_at', utcnow() - timedelta(minutes=1))]:
        async with repo.write() as db:
            setattr(await db.scalar(select(intake.Marker)), field_name, value)
        assert not await intake.skip_detail(platform, 'bird', post)
        assert not await ctx.save(platform, post)
    assert await ctx.save(platform, {**post, body: '我在门口捡到一只鹦鹉，寻找失主', 'title': '寻主'})
    assert not await intake.skip_detail(platform, 'bird')
    history = await usage_history(repo, tid)
    assert history['items'][1]['intake']['filtered'] == history['items'][1]['intake']['skipped_details'] == 1


@pytest.mark.asyncio
async def test_queued_uncertain_and_confirmed_outcomes(repo, monkeypatch):
    tid, _ = await start(repo, monkeypatch, exclude_irrelevant=True)
    async with repo.write() as db:
        db.add(m.RuntimeHeartbeat(instance=intake_review.INSTANCE, role='governance', accepting_tasks=True, seen_at=utcnow()))
    monkeypatch.setattr(bird_model, 'configuration', lambda: 'fixture')
    answers = iter([('其他无关', '今天也很开心', True), ('其他无关', '今天也很开心', False),
                    ('其他无关', '不存在的证据', True), ('捡拾收留', '今天也很开心', True), None])

    async def model(client, row, kind, platform, *, usage):
        async with repo.write() as db:
            job = await db.scalar(select(intake_review.Job).filter_by(state='running'))
            assert '今天' not in job.payload and '13900001111' not in row['content']
        usage.update(requested_at=utcnow(), prompt_tokens=12, completion_tokens=4)
        answer = next(answers)
        return answer, None if answer else {'code': 'timeout'}

    monkeypatch.setattr(bird_model, 'classify', model)
    worker = asyncio.create_task(intake_review.run(repo))
    try:
        for index in range(5):
            assert await ctx.save('xhs', {'note_id': str(index), 'desc': '今天也很开心，电话13900001111'}) == (index != 0)
        assert await ctx.save('xhs', {'note_id': '5', 'title': '鸟类科普公开课'})
        assert await ctx.save('xhs', {'note_id': '6', 'desc': '请看图'})
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
    async with repo.sessions() as db:
        assert all(job.payload is None for job in await db.scalars(select(intake_review.Job)))
        notes = {item.note_id: item for item in await db.scalars(select(ctx.TABLES['xhs'][0]))}
        assert notes['0'].bird_category == '其他无关' and not notes['0'].bird_review
        assert notes['3'].bird_category == '捡拾收留'
        assert all(notes[key].bird_review for key in ('1', '2', '4', '5', '6'))
    assert not await bird_governance.govern(repo)
    usage = (await task_usage(repo, tid, None))['intake']
    assert (usage['filtered'], usage['ai_calls'], usage['pending_review']) == (1, 5, 5)
    assert usage['prompt_tokens'] == 60 and usage['ai_cost_cny'] is None
    async with repo.sessions() as db:
        days = (await model_usage.snapshot(db))['by_day']
        assert sum(day['calls'] for day in days) == 5
        assert sum(day['total_tokens'] for day in days) == 80


@pytest.mark.asyncio
async def test_same_search_card_no_second_detail_no_metadata_before_filter(repo, monkeypatch):
    from media_platform.xhs.core import XiaoHongShuCrawler, save_managed_page
    import config
    monkeypatch.setattr(config, 'CRAWLER_MAX_SLEEP_SEC', 0)
    monkeypatch.setattr(config, 'CRAWLER_TYPE', 'search')
    monkeypatch.setattr(config, 'SAVE_DATA_OPTION', 'db')
    tid, _ = await start(repo, monkeypatch, exclude_irrelevant=True, enable_metadata=True)
    crawler = XiaoHongShuCrawler()
    identity = 'a' * 24
    card = {'id': identity, 'note_card': {'display_title': '新课'}}
    crawler.xhs_client = SimpleNamespace(get_note_by_id=AsyncMock(side_effect=[
        {'note_id': identity, 'title': '新课', 'desc': '今天开了一堂鸟类科普公开课，分享绘本故事。'},
        {'note_id': 'b' * 24, 'title': '公开课', 'desc': '一堂鸟类科普公开课'}]),
        get_share_metadata=AsyncMock())
    crawler.download_media = AsyncMock()
    complete = {'id': 'b' * 24, 'note_card': {'display_title': '公开课', 'desc': '一堂鸟类科普公开课', 'is_complete': True}}
    assert await save_managed_page(crawler, [card, card, complete], 'id') == ([], [])
    assert crawler.xhs_client.get_note_by_id.await_count == 2
    crawler.xhs_client.get_share_metadata.assert_not_awaited()
    assert crawler.download_media.await_count == 2
    assert (await task_usage(repo, tid, None))['intake']['skipped_details'] == 1


@pytest.mark.asyncio
async def test_manual_review_clears_marker_and_no_ai_when_paused(repo, monkeypatch):
    await start(repo, monkeypatch, exclude_irrelevant=True)
    assert await ctx.save('xhs', {'note_id': 'n', 'desc': '今天也很开心'})
    async with repo.write() as db:
        model = ctx.TABLES['xhs'][0]
        row = await db.scalar(select(model))
        assert row.bird_review and not await db.scalar(select(intake_review.Job))
        source = await db.get(m.CrawlerSource, row.observed_source)
        await intake.remember(db, intake.scope('xhs', 'n', source), vars(row), intake.Decision('其他无关', '规则', '测试'))
    assert await intake.skip_detail('xhs', 'n')
    await bird_governance.review(repo, 'xhs', 'content', row.id, SimpleNamespace(
        source_ts=row.last_modify_ts, updated_at=row.bird_updated_at, category='现场目击', reward=None, reason='人工看图'))
    assert not await intake.skip_detail('xhs', 'n')
    assert not await ctx.save('xhs', {'note_id': 'n', 'desc': '看图，鸟类科普公开课'})
    async with repo.sessions() as db:
        assert (await db.get(model, row.id)).bird_category == '现场目击'


@pytest.mark.asyncio
async def test_abandoned_review_is_reclaimed_once_and_timeout_retains_post(repo, monkeypatch):
    tid, shard = await start(repo, monkeypatch, exclude_irrelevant=True)
    async with repo.write() as db:
        db.add(m.RuntimeHeartbeat(instance=intake_review.INSTANCE, role='governance', accepting_tasks=True, seen_at=utcnow()))
        task = await db.get(m.CrawlerTask, tid)
        account = await db.get(m.CrawlerAccount, shard['account_id'])
        source = await db.get(m.CrawlerSource, account.source_id)
        row = {'note_id': 'test', 'desc': '今天也很开心'}
        key = await intake_review.submit(db, task, source, 'test', row, intake.birds.REVISION, intake.visible(row))
        await db.flush()
        job = await db.get(intake_review.Job, key)
        job.state, job.lease_until = 'running', utcnow() - timedelta(seconds=1)
    monkeypatch.setattr(bird_model, 'configuration', lambda: 'fixture')
    model = AsyncMock(return_value=(('其他无关', '今天也很开心', True), None))
    monkeypatch.setattr(bird_model, 'classify', model)
    await asyncio.gather(intake_review.review_one(repo), intake_review.review_one(repo))
    assert not await ctx.save('xhs', row)
    model.assert_awaited_once()
    monkeypatch.setattr(intake_review, 'WAIT_SECONDS', 0)
    assert await ctx.save('xhs', {**row, 'note_id': 'timeout'})
    async with repo.sessions() as db:
        note = ctx.TABLES['xhs'][0]
        assert (await db.scalar(select(note).filter_by(note_id='timeout'))).bird_review
