"""Offline file/device fixtures and cross-channel admission on disposable databases."""
import asyncio
import base64
import hashlib
import json
import os
from contextlib import asynccontextmanager
from datetime import timedelta
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select, func

from api.main import app
from api.services import media_store, record_deletion, task_deletion, task_results, task_store, workbuddy_media
from api.services import workbuddy_sync as sync
from database import task_mapping as ctx, task_models as m, workbuddy as wb
from tests.test_request_controls import start
from tests.test_runs_media import Bucket, png
from tests.test_task_queue import repo
from workbuddy_pc.__main__ import Device
from workbuddy_pc.scanner import Scan


def clue(identity='a' * 24):
    return dict(platform='xhs', day='2026-12-25', media=[], missing=False, raw={
        'clue_id': '20261225-01', '笔记链接': 'https://www.xiaohongshu.com/explore/' + identity + '?temp=hidden',
        '标题': '鸟', '正文文字': '捡到受伤的小鸟', '命中关键词': ['捡到', '小鸟'], '城市': '深圳市', '详细地点': '南山区',
        '更新时间': '2026-12-25 15:34'})


def test_ids_dates_and_isolated_directories(tmp_path):
    assert wb.business_id('wb', 'https://weibo.com/100/z0JH2lOMb') == '3501756485200075'
    assert wb.business_id('wb', 'https://m.weibo.cn/detail/3501756485200075') == '3501756485200075'
    assert wb.business_id('dy', 'https://www.douyin.com/video/1234567890123456789') == '1234567890123456789'
    assert wb.business_id('xhs', 'https://bad.example/explore/' + 'a'*24) is None
    assert wb.parse_date('12月31日 17:04', wb.parse_date('2026-01-01')).year == 2025
    assert wb.parse_date('昨天 20:34', wb.parse_date('2026-01-01')) == wb.parse_date('2025-12-31 20:34')
    directory = tmp_path / 'parrot_clues' / '2020-12-25'
    (directory / 'images').mkdir(parents=True)
    (directory / 'clues.json').write_text('{', encoding='utf8')
    (directory / 'clues.csv').write_text('clue_id,笔记链接,图片本地路径\na,link,../other.png', encoding='utf-8-sig')
    (directory.parent / 'other.png').write_bytes(png('red'))
    first = Scan(tmp_path, tmp_path)
    first.scan('2020-12-25', '2020-12-25', settle=0)
    assert first.entries[0]['missing'] and not first.files
    first.commit('test')
    with first.connect() as db:
        assert db.execute('SELECT clue FROM pending_media').fetchall() == [('a',)]
    (directory / 'images' / 'a_1.png').write_bytes(png('blue'))
    second = Scan(tmp_path, tmp_path)
    second.scan(settle=0)
    assert len(second.files) == 1 and second.entries[0]['media'][0]['role'] == 'image'
    second.commit('test-2')
    with second.connect() as db:
        assert db.execute('SELECT COUNT(*) FROM pending_media').fetchone() == (0,)
    (directory / 'images' / 'a_2.png').write_bytes(png('green'))
    later = Scan(tmp_path, tmp_path)
    later.scan(settle=0)
    assert len(later.files) == 2


async def save_import(repo, item):
    async with repo.write() as db:
        return await wb.ingest(db, item)


@pytest.mark.asyncio
async def test_video_keeps_verified_offset_when_disk_fills(repo, monkeypatch, tmp_path):
    data = b'video-content'
    digest = hashlib.sha256(data).hexdigest()
    part = tmp_path / (digest + '.part')
    monkeypatch.setattr(workbuddy_media, 'STAGING', tmp_path)
    monkeypatch.setattr(workbuddy_media, 'CHUNK', 8)
    monkeypatch.setattr(workbuddy_media, 'present', lambda *args: False)
    monkeypatch.setattr(media_store, 'free_space_gib', lambda: available)
    monkeypatch.setenv('CRAWLER_MEDIA_MIN_FREE_GIB', '6')
    available = 10
    offsets = []

    async def call(op, **kwargs):
        nonlocal available
        offset = kwargs['offset']
        offsets.append(offset)
        available = 5
        return base64.b64encode(data[offset:offset+8])

    def upload(path, key, sha256, size):
        assert path == part and path.read_bytes() == data
        assert sha256 == digest and size == len(data)

    monkeypatch.setattr(workbuddy_media, 'put', upload)
    async with repo.write() as db:
        db.add(m.RuntimeHeartbeat(instance=sync.INSTANCE, role=sync.INSTANCE))
    await sync.command(repo, 'sync', str(uuid4()))
    run = await sync.claim(repo)
    client = SimpleNamespace(call=call)
    with pytest.raises(workbuddy_media.MediaUnavailable, match='中转盘'):
        await workbuddy_media.send(repo, run, client, 'video.mp4', digest, len(data))
    assert part.read_bytes() == data[:8]
    available = 10
    assert await workbuddy_media.send(repo, run, client, 'video.mp4', digest, len(data))
    assert offsets == [0, 8] and not part.exists()


@pytest.mark.asyncio
async def test_disk_pause_retries_only_unfinished_posts_and_keeps_partial_images(repo, monkeypatch, tmp_path):
    now = task_store.utcnow()
    monkeypatch.setattr(sync, 'utcnow', lambda: now)
    bucket = Bucket()
    monkeypatch.setattr(media_store, 'client', lambda: bucket)
    monkeypatch.setattr(workbuddy_media, 'STAGING', tmp_path)
    monkeypatch.setenv('CRAWLER_MEDIA_MIN_FREE_GIB', '6')
    available = 10
    monkeypatch.setattr(media_store, 'free_space_gib', lambda: available)
    samples = [png('blue'), png('red')]
    files = {hashlib.sha256(data).hexdigest(): data for data in samples}
    item = clue()
    item['media'] = [dict(role='image', ext='png', sha256=digest, size=len(data)) for digest, data in files.items()]
    text = clue('c' * 24)
    assert (await save_import(repo, text))[0].media_status == 'none'
    posts = [item]

    async def call(op, **kwargs):
        nonlocal available
        if op == 'status':
            return dict(directories={'xhs': True}, current='')
        if op == 'scan':
            return dict(total=len(posts), errors=[])
        if op == 'item':
            return posts[kwargs['index']]
        assert op == 'chunk'
        available = 5
        return base64.b64encode(files[kwargs['sha256']]).decode()

    @asynccontextmanager
    async def connection(**kwargs):
        yield SimpleNamespace(call=call)

    monkeypatch.setattr(sync, 'connect', connection)
    await sync.probe(repo)
    run = await sync.claim(repo)
    await sync.synchronize(repo, run, SimpleNamespace(call=call))
    model = ctx.TABLES['xhs'][0]
    async with repo.sessions() as db:
        first = await sync.status(db)
        assert first['last']['stats']['failed'] == 1
        assert first['next_media_retry_at'] == task_store.iso(now + timedelta(minutes=1))
        row = await db.scalar(select(model).where(model.note_id == 'a' * 24))
        assert row.media_status == 'failed' and len(media_store.object_keys(row)) == 1
        failed_at = row.media_updated_at
    now += timedelta(minutes=2)
    await sync.probe(repo)
    assert await sync.claim(repo) is None
    available = 10
    posts.append(clue('b' * 24))
    await sync.probe(repo)
    await sync.probe(repo)
    retry = await sync.claim(repo)
    assert retry.mode == 'retry' and retry.start_day == retry.end_day == item['day']
    await sync.synchronize(repo, retry, SimpleNamespace(call=call))
    async with repo.sessions() as db:
        final = await sync.status(db)
        assert final['last']['status'] == 'done' and final['last']['total'] == 1
        assert not final['current'] and not final['next_media_retry_at']
        assert await db.scalar(select(func.count()).select_from(model)) == 2
        row = await db.scalar(select(model).where(model.note_id == 'a' * 24))
        assert row.media_status == 'ready' and row.media_updated_at > failed_at
        assert len(media_store.object_keys(row)) == 2 and len(bucket.puts) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize('online_first', [True, False])
async def test_merge_preserves_task_and_deletion(repo, monkeypatch, online_first):
    task_id, shard = await start(repo, monkeypatch)
    identity = 'a' * 24
    online = dict(note_id=identity, title='鸟', desc='捡到受伤的小鸟，已经送医', source_keyword='其他词')
    if online_first:
        assert await ctx.save('xhs', online)
    post, status = await save_import(repo, clue())
    assert status == ('linked' if online_first else 'new')
    if not online_first:
        assert not post.reusable_detail and not await ctx.admitted(identity)
        assert await ctx.save('xhs', online)
    assert (await save_import(repo, clue()))[1] == 'skipped'
    async with repo.sessions() as db:
        assert await db.scalar(select(func.count()).select_from(m.ContentSource)) == 2
        assert (await db.scalar(select(m.CrawlerTaskContentMap))).account_id == shard['account_id']
        assert (await db.get(m.CrawlerTask, task_id)).content_count == 1
    query, _ = task_results.statement('xhs', 'content', source='both', keyword='捡到', deduplicate=True)
    result = await task_results.results(repo, query, 5, 0)
    assert result['total'] == 1 and result['items'][0]['desc'] == online['desc']
    assert result['items'][0]['data_source'] == 'both' and result['items'][0]['city']
    by_task, _ = task_results.statement('xhs', 'content', task_id=task_id, deduplicate=True)
    scoped = await task_results.results(repo, by_task, 5, 0)
    assert scoped['items'][0]['workbuddy_first'] is (not online_first)
    await repo.finish(shard['lease_token'], 'completed')
    await task_deletion.remove(repo, task_id)
    async with repo.sessions() as db:
        assert await db.get(ctx.TABLES['xhs'][0], post.id)
    selection = SimpleNamespace(platform='xhs', kind='content', record_ids=[post.id], task_id=None)
    impact = await record_deletion.preview(repo, selection)
    assert impact['sources'] == ['glimmer', 'workbuddy']
    selection.confirmation = impact['confirmation']
    await record_deletion.remove(repo, selection)
    assert await save_import(repo, clue()) == (None, 'skipped')


@pytest.mark.asyncio
async def test_file_removed_between_scan_and_upload(repo, monkeypatch, tmp_path):
    root = tmp_path / 'clues'
    day = root / 'parrot_clues' / '2020-12-25'
    (day / 'images').mkdir(parents=True)
    for folder in ('parrot_clues_douyin', 'parrot_clues_weibo'):
        (root / folder).mkdir()
    original = day / 'images' / '20261225-01_1.png'
    original.write_bytes(png('blue'))
    posts = [clue()['raw'], dict(clue('b' * 24)['raw'], clue_id='20261225-02')]
    (day / 'clues.json').write_text(json.dumps(posts), encoding='utf8')
    (tmp_path / 'device.key').write_bytes(os.urandom(32))
    device = Device(tmp_path)
    device.active = True
    bucket = Bucket()
    monkeypatch.setattr(media_store, 'client', lambda: bucket)
    monkeypatch.setattr(media_store, 'free_space_gib', lambda: 10)
    monkeypatch.setattr(workbuddy_media, 'STAGING', tmp_path)
    async with repo.write() as db:
        db.add(m.RuntimeHeartbeat(instance=sync.INSTANCE, role=sync.INSTANCE))

    for attempt in range(2):
        await sync.command(repo, 'sync', str(uuid4()))
        run = await sync.claim(repo)
        device.batch = run.batch
        device.snapshot = Scan(tmp_path, root)
        device.snapshot.scan(settle=0)
        device.scanning = asyncio.get_running_loop().create_future()
        device.scanning.set_result(None)
        if not attempt:
            original.unlink()
        await sync.synchronize(repo, run, SimpleNamespace(call=device.dispatch))
        async with repo.sessions() as db:
            summary = await db.get(m.WorkbuddyRun, run.batch)
            stats = json.loads(summary.stats)
            assert await db.scalar(select(func.count()).select_from(ctx.TABLES['xhs'][0])) == 2
            assert not await db.scalar(select(m.CrawlerMediaObject.writer_lease))
            if not attempt:
                assert summary.status == 'partial' and stats['failed'] == 1 and stats['new'] == 2
                assert '本地媒体' in summary.errors
                original.write_bytes(png('blue'))
            else:
                assert summary.status == 'done' and stats['updated'] == 1 and stats['images'] == 1
                assert stats['skipped'] == 1 and len(bucket.puts) == 1


@pytest.mark.asyncio
async def test_reparse_links_existing_post_and_keeps_manual_review(repo, monkeypatch):
    _, shard = await start(repo, monkeypatch)
    identity = 'a' * 24
    assert await ctx.save('xhs', dict(note_id=identity, title='在线原文', desc='捡到受伤的小鸟'))
    async with repo.write() as db:
        row = await db.scalar(select(ctx.TABLES['xhs'][0]))
        row.lead_status = 'verified'
    with monkeypatch.context() as patch:
        patch.setattr(wb, 'business_id', lambda *args: None)
        assert await save_import(repo, clue()) == (None, 'review')
    row, outcome = await save_import(repo, clue())
    assert outcome == 'linked' and row.title == '在线原文' and row.lead_status == 'verified'
    async with repo.sessions() as db:
        details = await wb.details(db, 'xhs', identity)
        assert len(details['sources']) == 2 and len(details['observations']) == 1
        assert any('title' in s['conflicts'] for s in details['sources'])
    await repo.finish(shard['lease_token'], 'completed')


@pytest.mark.asyncio
async def test_control_retries_and_media(repo, monkeypatch, tmp_path):
    async with repo.write() as db:
        db.add(m.RuntimeHeartbeat(instance=sync.INSTANCE, role=sync.INSTANCE, accepting_tasks=True))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://10.101.2.39:8791',
                                  headers={'origin':'http://10.101.2.39:8791'}) as client:
        base = '/api/workers/workbuddy-pc/'
        command = {'action':'stop', 'request_id':str(uuid4()), 'expected_version':0}
        assert not (await client.post(base+'control', json=command)).json()['enabled']
        assert (await client.post(base+'control', json=command)).status_code == 202
        assert (await client.post(base+'sync', json={'request_id':str(uuid4())})).status_code == 409
        command.update(action='start', request_id=str(uuid4()), expected_version=1)
        assert (await client.post(base+'control', json=command)).json()['enabled']
        for _ in range(2):
            assert (await client.post(base+'sync', json={'request_id':str(uuid4())})).status_code == 202
    data = png('green')
    bucket = Bucket()
    monkeypatch.setattr(media_store, 'client', lambda: bucket)
    monkeypatch.setattr(media_store, 'free_space_gib', lambda: 10)
    monkeypatch.setattr(workbuddy_media, 'STAGING', tmp_path)
    digest = hashlib.sha256(data).hexdigest()
    (tmp_path / (digest + '.part')).write_bytes(data[:4])

    async def call(op, **args):
        if op == 'scan':
            return dict(total=2, errors=[])
        if op == 'item':
            item = clue('ab'[args['index']] * 24)
            item['media'] = [dict(role='image', ext='png', size=len(data), sha256=digest)]
            return item
        if op == 'chunk':
            assert args['offset'] == 4
            return base64.b64encode(data[4:]).decode()
        assert op == 'commit'

    run = await sync.claim(repo)
    assert await sync.claim(repo) is None
    await sync.synchronize(repo, run, SimpleNamespace(call=call))
    assert len(bucket.puts) == 1
    async with repo.sessions() as db:
        summary = await sync.status(db)
        assert not summary['current']
        assert summary['last']['stats'] == dict(scanned=2, new=2, images=1, reused=1)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
        result = (await client.get('/api/data/records?platform=xhs&source=workbuddy')).json()
        assert result['total'] == 2
        details = await client.get(f"/api/data/records/xhs/{result['items'][0]['id']}/sources")
        assert 'hidden' not in details.text and len(details.json()['observations']) == 1


@pytest.mark.asyncio
@pytest.mark.skipif(os.getenv('MEDIACRAWLER_RUN_MYSQL_QA') != '1', reason='requires an isolated MySQL')
async def test_mysql_source_race(monkeypatch, authorized_test_accounts):
    repo = task_store.TaskRepository()
    other = task_store.TaskRepository()
    assert not repo.sqlite
    monkeypatch.setattr(task_store, '_repo', repo)
    try:
        _, shard = await start(repo, monkeypatch)
        identity = uuid4().hex[:24]
        await asyncio.gather(ctx.save('xhs', dict(note_id=identity, desc='捡到一只鸟')),
                             save_import(other, clue(identity)))
        rows = await task_results.results(repo, task_results.statement('xhs', 'content', source='both')[0], 5, 0)
        assert sum(r['note_id'] == identity for r in rows['items']) == 1
        await repo.finish(shard['lease_token'], 'completed')
    finally:
        await other.close()
        await repo.close()
