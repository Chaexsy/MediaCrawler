"""Hourly import scheduling and fenced background consumption outside browser slots."""
import asyncio
from contextlib import asynccontextmanager
from datetime import timedelta
import json
import logging
from uuid import uuid4

from sqlalchemy import select

from database import task_models as m, workbuddy
from douyin_pc.protocol import connect, PCError, TIMEOUT
from workbuddy_pc import DEVICE_DIR, DIRECTORIES
from . import media_store
from .task_store import utcnow, iso

INSTANCE = 'workbuddy-pc'
Run = m.WorkbuddyRun
Job = m.WorkbuddyJob
LOG = logging.getLogger(__name__)
ACTIVE = ('running', 'queued')
RETRY_MINUTES = (1, 5, 15)
NEXT_BATCH = select(Run).where(Run.status.in_(ACTIVE)).order_by(
    (Run.status == 'running').desc(), Run.created_at, Run.batch).limit(1)


def describe(row):
    if not row:
        return None
    duration = ((row.finished_at or utcnow()) - row.started_at).total_seconds() if row.started_at else 0
    return dict(batch=row.batch, mode=row.mode, start=row.start_day, end=row.end_day, status=row.status,
                started_at=iso(row.started_at), finished_at=iso(row.finished_at), seconds=max(0, int(duration)),
                total=row.total, stats=json.loads(row.stats), errors=json.loads(row.errors))


def increment(run, field):
    stats = json.loads(run.stats)
    stats[field] = stats.get(field, 0) + 1
    run.stats = json.dumps(stats)


def report_error(run, reason):
    errors = json.loads(run.errors)
    if reason not in errors and len(errors) < 30:
        run.errors = json.dumps([*errors, reason], ensure_ascii=False)


def connected(beat):
    return bool(beat and beat.seen_at > utcnow() - timedelta(seconds=TIMEOUT))


async def pending_media(db):
    """Only files that reached the upload step can be retried from the PC."""
    from database.task_mapping import TABLES

    media, observation = m.WorkbuddyMedia, m.WorkbuddyObservation
    days = {}
    for platform in DIRECTORIES:
        model, _, key = TABLES[platform]
        query = (select(observation.discovery_date, observation.business_id)
                 .select_from(media).join(model, model.id == media.result_id)
                 .join(observation, observation.business_id == getattr(model, key))
                 .where(media.platform == platform, media.ready.is_(False), model.withdrawn.is_(False),
                        observation.platform == platform, observation.deleted.is_(False)).distinct())
        for day, identity in await db.execute(query):
            days.setdefault(day, set()).add((platform, identity))
    return days


async def update_retries(db, run):
    # Keep the schedule across worker restarts. Each retry is a new fenced batch,
    # since the PC snapshot and the job receipts belong to a single batch.
    beat = await db.get(m.RuntimeHeartbeat, INSTANCE)
    state = json.loads(beat.environment_json or '{}')
    previous = state.get('media_retries', {})
    retries = {}
    outstanding = await pending_media(db)
    for day, posts in outstanding.items():
        scheduled = previous.get(day)
        if scheduled and run.mode == 'retry' and run.start_day == day:
            report_error(run, f'{day} 仍有 {len(posts)} 条记录的媒体未上传，请检查源文件和存储状态')
            attempt = scheduled['attempt'] + 1
        elif scheduled and len(posts) <= scheduled['count']:
            retries[day] = scheduled
            continue
        else:
            attempt = 0
        due = None
        if attempt < len(RETRY_MINUTES):
            due = iso(utcnow() + timedelta(minutes=RETRY_MINUTES[attempt]))
        retries[day] = dict(attempt=attempt, at=due, count=len(posts))
    state['media_retries'] = retries
    beat.environment_json = json.dumps(state)


def next_retry(state):
    return min(((item['at'], day) for day, item in state.get('media_retries', {}).items()
                if item['at']), default=(None, None))


async def status(db):
    beat = await db.get(m.RuntimeHeartbeat, INSTANCE)
    state = json.loads(beat.environment_json or '{}') if beat else {}
    current = await db.scalar(NEXT_BATCH)
    last = await db.scalar(select(Run).where(Run.finished_at.is_not(None)).order_by(Run.finished_at.desc()).limit(1))
    return dict(online=connected(beat), enabled=beat.accepting_tasks if beat else True,
                last_heartbeat=iso(beat.seen_at) if beat else None, current=describe(current), last=describe(last),
                next_media_retry_at=next_retry(state)[0] if beat and beat.accepting_tasks else None,
                version=state.get('version', 0), next_run_at=state.get('next') if beat and beat.accepting_tasks else None,
                directories=state.get('directories', {}), scanning=state.get('current', ''))


async def command(repo, action, request_id, *, version=None, start=None, end=None):
    async with repo.write() as db:
        beat = await db.get(m.RuntimeHeartbeat, INSTANCE)
        if not connected(beat):
            raise ValueError('Workbuddy 本地 PC 离线')
        state = json.loads(beat.environment_json or '{}')
        if action in ('start', 'stop'):
            if state.get('request') == request_id:
                return await status(db)
            if version != state.get('version', 0):
                raise ValueError('Worker 状态已变化，请刷新后重试')
            beat.accepting_tasks = action == 'start'
            state.update(version=version + 1, request=request_id)
            if action == 'start':
                state.pop('next', None)
            beat.environment_json = json.dumps(state)
        else:
            if not beat.accepting_tasks:
                raise ValueError('请先启动 Workbuddy 导入')
            if await db.get(Run, request_id):
                return await status(db)
            matching = await db.scalar(select(Run).where(Run.status.in_(ACTIVE), Run.mode != 'retry',
                                                        Run.start_day == start, Run.end_day == end))
            if not matching:
                db.add(Run(batch=request_id, mode='range' if start else 'manual', start_day=start, end_day=end))
        await db.flush()
        return await status(db)


async def probe(repo):
    async with repo.sessions() as db:
        beat = await db.get(m.RuntimeHeartbeat, INSTANCE)
        enabled = beat.accepting_tasks if beat else True
    async with asyncio.timeout(5), connect(directory_env=DEVICE_DIR) as client:
        message = await client.call('status', enabled=enabled)
    async with repo.write() as db:
        beat = await db.get(m.RuntimeHeartbeat, INSTANCE)
        now = utcnow()
        if not beat:
            beat = m.RuntimeHeartbeat(instance=INSTANCE, role=INSTANCE, accepting_tasks=True, started_at=now)
            db.add(beat)
        state = json.loads(beat.environment_json or '{}')
        state.update(directories=message['directories'], current=message['current'])
        beat.seen_at = now
        due, day = next_retry(state)
        hourly = not state.get('next') or state['next'] <= iso(now)
        retry = due and due <= iso(now) and media_store.has_space()
        if beat.accepting_tasks and enabled and (hourly or retry):
            current = await db.scalar(NEXT_BATCH)
            if not current and hourly:
                db.add(Run(batch=str(uuid4()), mode='hourly'))
            elif not current:
                db.add(Run(batch=str(uuid4()), mode='retry', start_day=day, end_day=day))
            if hourly and (not current or not current.start_day):
                state['next'] = iso(now + timedelta(hours=1))
        beat.environment_json = json.dumps(state)


async def monitor(repo):
    while True:
        try:
            await probe(repo)
        except (PCError, TimeoutError):
            pass
        except Exception as exc:
            LOG.warning('Workbuddy 心跳异常 %s', type(exc).__name__)
        await asyncio.sleep(5)


class Interrupted(Exception):
    pass


@asynccontextmanager
async def transaction(repo, batch, lease):
    async with repo.write() as db:
        beat = await db.get(m.RuntimeHeartbeat, INSTANCE)
        run = await db.get(Run, batch)
        if not beat.accepting_tasks or run.lease != lease or run.status != 'running':
            raise Interrupted()
        run.lease_until = utcnow() + timedelta(seconds=90)
        yield db, run


async def claim(repo):
    def eligible(run, beat):
        return run and connected(beat) and beat.accepting_tasks and (not run.lease_until or run.lease_until <= utcnow())
    async with repo.sessions() as db:
        if not eligible(await db.scalar(NEXT_BATCH), await db.get(m.RuntimeHeartbeat, INSTANCE)):
            return None
    async with repo.write() as db:
        run = await db.scalar(NEXT_BATCH)
        if eligible(run, await db.get(m.RuntimeHeartbeat, INSTANCE)):
            run.status, run.lease = 'running', str(uuid4())
            run.started_at = run.started_at or utcnow()
            run.lease_until = utcnow() + timedelta(seconds=90)
            return run


async def process_item(repo, run, client, item, fingerprint):
    from database.task_mapping import TABLES
    from .workbuddy_media import transfer, MediaUnavailable, set_status

    key = (run.batch, fingerprint)
    label = f"{item['platform']} {item['day']} {workbuddy.clean(item['raw'].get('clue_id'))[:32]}"
    async with transaction(repo, run.batch, run.lease) as (db, current):
        job = await db.get(Job, key)
        if job and job.status in ('done', 'failed'):
            return job.status == 'done'
        if not job:
            row, outcome = await workbuddy.ingest(db, item)
            job = Job(batch=run.batch, fingerprint=fingerprint, platform=item['platform'], status='pending',
                      result_id=row.id if row else None, outcome=outcome)
            db.add(job)
            increment(current, 'scanned')
            increment(current, outcome)
            if outcome == 'review':
                report_error(current, f'{label} 原帖链接待检查')
    failure = None
    if job.result_id:
        for media in item['media']:
            try:
                await transfer(repo, run, client, job, media)
            except MediaUnavailable as exc:
                failure = f'{label} {exc}'
            except media_store.STORAGE_ERRORS as exc:
                failure = f'{label} 媒体上传或校验失败（{type(exc).__name__}）'
    async with transaction(repo, run.batch, run.lease) as (db, current):
        job = await db.get(Job, key)
        job.status = 'failed' if failure else 'done'
        if failure:
            job.error = failure[:255]
            increment(current, 'failed')
            report_error(current, failure)
        if job.result_id and item['media']:
            row = await db.get(TABLES[job.platform][0], job.result_id)
            if row and not row.withdrawn:
                status = 'partial' if item['missing'] else 'ready'
                if failure:
                    status = 'failed'
                if status != row.media_status:
                    set_status(row, status)
        if job.result_id and (item['missing'] or failure):
            increment(current, 'missing')
    return not failure


async def synchronize(repo, run, client):
    retry_posts = None
    if run.mode == 'retry':
        async with repo.sessions() as db:
            retry_posts = (await pending_media(db)).get(run.start_day, set())
    while True:
        plan = await client.call('scan', batch=run.batch, start=run.start_day, end=run.end_day)
        async with transaction(repo, run.batch, run.lease) as (_, current):
            if not plan.get('busy'):
                current.total = plan['total']
                for message in plan['errors']:
                    report_error(current, message)
                break
        await asyncio.sleep(1)
    failed = False
    for index in range(plan['total']):
        item = await client.call('item', batch=run.batch, index=index)
        if retry_posts is not None:
            identity = workbuddy.business_id(item['platform'], item['raw'].get('笔记链接'))
            if (item['platform'], identity) not in retry_posts:
                continue
        fingerprint = workbuddy.digest([index, item])
        try:
            if not await process_item(repo, run, client, item, fingerprint):
                failed = True
        except (PCError, Interrupted, TimeoutError):
            raise
        except Exception as exc:
            failed = True
            error = f"{item['platform']} {item['day']} 第 {index + 1} 条处理失败 ({type(exc).__name__})"
            async with transaction(repo, run.batch, run.lease) as (db, current):
                job = await db.get(Job, (run.batch, fingerprint))
                if not job:
                    job = Job(batch=run.batch, fingerprint=fingerprint, platform=item['platform'])
                    db.add(job)
                    increment(current, 'scanned')
                job.status, job.error = 'failed', error
                increment(current, 'failed')
                report_error(current, error)
    if retry_posts is None and not failed and not plan['errors']:
        await client.call('commit', batch=run.batch)
    async with transaction(repo, run.batch, run.lease) as (db, current):
        await update_retries(db, current)
        if retry_posts is not None:
            current.total = json.loads(current.stats).get('scanned', 0)
        current.status = 'partial' if json.loads(current.errors) else 'done'
        current.finished_at = utcnow()
        current.lease = current.lease_until = None


async def consume(repo):
    while True:
        run = None
        try:
            run = await claim(repo)
            if run:
                async with connect(directory_env=DEVICE_DIR) as client:
                    await synchronize(repo, run, client)
        except Exception as exc:
            LOG.warning('Workbuddy 同步等待恢复 %s', type(exc).__name__)
            if run:
                try:
                    async with repo.write() as db:
                        current = await db.get(Run, run.batch)
                        if current.lease == run.lease:
                            current.lease = current.lease_until = None
                            current.status = 'queued'
                except Exception:
                    LOG.warning('Workbuddy 等待租约到期后继续')
        await asyncio.sleep(3)
