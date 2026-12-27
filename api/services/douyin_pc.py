"""ECS queue policy. Only the scheduler and worker mount the private Unix socket."""
import asyncio
import json
import os
import time
from datetime import timedelta, timezone

from sqlalchemy import select

from database import task_models as m
from douyin_pc.protocol import INTERVAL, MESSAGES, PC_DIR, TIMEOUT, PCError, connect

INSTANCE = 'douyin-pc'


def managed(platform):
    return platform == 'dy' and bool(os.environ.get(PC_DIR) or os.environ.get('MEDIACRAWLER_TASK_ROLE'))


async def affected_tasks(db):
    task = m.CrawlerTask
    return list(await db.scalars(select(task).where(
        task.platform == 'dy', task.status != 'archived',
        task.status.in_(('queued', 'running', 'pausing', 'stopping')) |
        ((task.status == 'awaiting_login') & (task.purpose == 'crawl')) |
        task.next_run_at.is_not(None) |
        task.task_id.in_(select(m.CrawlerTaskShard.task_id).where(m.CrawlerTaskShard.lease_token.is_not(None)))
    ).order_by(task.task_id)))


async def pending_control(db):
    return await db.scalar(select(m.PCControl).where(m.PCControl.status == 'pending'))


async def status(db, *, details=False):
    from .task_store import utcnow
    from tools.browser_environment import CHROMIUM_VERSION, PLAYWRIGHT_VERSION
    beat = await db.get(m.RuntimeHeartbeat, INSTANCE)
    online = bool(beat and beat.seen_at > utcnow() - timedelta(seconds=TIMEOUT))
    info = json.loads(beat.environment_json or '{}') if beat else {}
    incompatible = (('playwright' in info or 'browser' in info) and
                    (info.get('playwright'), info.get('browser')) != (PLAYWRIGHT_VERSION, CHROMIUM_VERSION))
    pending = await pending_control(db)
    state = 'offline'
    if online:
        state = 'online'
        if info.get('connecting'):
            state = 'connecting'
        elif pending:
            state = 'starting' if pending.action == 'start' else 'stopping'
        elif info.get('desired_running') is False:
            state = 'stopped'
        elif info.get('version') and not info.get('process_id'):
            state = 'browser'
        elif not info.get('proxy_ready'):
            state = 'proxy'
        elif not info.get('browser_ready') or incompatible:
            state = 'browser'
        elif info.get('busy'):
            state = 'busy'
    result = dict(state=state, online=online, ready=state in ('online', 'busy'), busy=state == 'busy',
                  browser_ready=online and bool(info.get('browser_ready')) and not incompatible,
                  browser=info.get('browser'), playwright=info.get('playwright'),
                  proxy_ready=online and bool(info.get('proxy_ready')),
                  last_heartbeat=beat.seen_at.isoformat() + 'Z' if beat else None,
                  error=MESSAGES.get(state) if state != 'busy' else None, current=None)
    if state == 'browser' and incompatible:
        result['error'] = f'本地浏览器版本校验未通过，需要 Playwright {PLAYWRIGHT_VERSION} 与 Chromium {CHROMIUM_VERSION}'
    if details:
        last = await db.scalar(select(m.PCControl).order_by(m.PCControl.created_at.desc()).limit(1))
        result.update({key: info.get(key) for key in ('version', 'hostname', 'process_id', 'manager_pid', 'desired_running')})
        result['can_control'] = bool(online and info.get('version') and not pending and not info.get('connecting'))
        result['control_error'] = last.error if last else None
        result['affected'] = [dict(task_id=t.task_id, name=t.name, purpose=t.purpose, status=t.status,
                                   scheduled=bool(t.next_run_at)) for t in await affected_tasks(db)]
    if online and info.get('shard_id'):
        shard = await db.get(m.CrawlerTaskShard, info['shard_id'])
        if shard and shard.lease_token and shard.task_id == info.get('task_id') and shard.account_id == info.get('account_id'):
            account = await db.get(m.CrawlerAccount, shard.account_id)
            task = await db.get(m.CrawlerTask, shard.task_id)
            result['current'] = dict(account=account.name, task=task.name, task_id=task.task_id,
                                     page=shard.current_page, shard=shard.target_index + 1, target=shard.target,
                                     purpose=task.purpose)
    return result


async def control(repo, request):
    from .task_store import report, utcnow
    request_id = str(request.request_id)
    ids = sorted(str(task_id) for task_id in request.affected_task_ids)
    async with repo.write() as db:
        old = await db.get(m.PCControl, request_id)
        if old:
            if (old.action, old.expected_version, json.loads(old.affected_json)) != (request.action, request.expected_version, ids):
                raise ValueError(MESSAGES['stale'])
            return dict(request_id=request_id, status=old.status, error=old.error)
        device = await status(db, details=True)
        if not device['can_control'] or device['version'] != request.expected_version:
            raise ValueError(device['error'] or MESSAGES['stale'])
        if (request.action == 'start') == device['desired_running']:
            raise ValueError(MESSAGES['stale'])
        tasks = await affected_tasks(db) if request.action == 'stop' else []
        if ids != [task.task_id for task in tasks]:
            raise ValueError('受影响任务已变化，请刷新后重新确认')
        now = utcnow()
        db.add(m.PCControl(request_id=request_id, action=request.action, expected_version=request.expected_version,
                           affected_json=json.dumps(ids), created_at=now, expires_at=now + timedelta(seconds=120),
                           status='pending'))
        for task in tasks:
            task.schedule_enabled = False
            task.next_run_at = task.schedule_planned_at = None
            if task.status not in ('completed', 'draft', 'stopping', 'stopped'):
                pause = task.purpose == 'crawl'
                task.control_requested = 'pause' if pause else 'stop'
                for shard in await repo.shards(db, task.task_id):
                    if not shard.lease_token and shard.status not in ('completed', 'skipped'):
                        shard.status = 'paused' if pause else 'stopped'
                await repo.aggregate(db, task)
            report(db, task, '用户停止本地 Worker，任务及定时计划已挂起', 'pc_control')
        return dict(request_id=request_id, status='pending', error=None)


async def dispatch_control(repo, reply):
    """Release the queue lock before contacting the device. Its acknowledgement survives reconnects."""
    from .task_store import utcnow
    async with repo.write() as db:
        cmd = await pending_control(db)
        if not cmd:
            return
        now = utcnow()
        if reply and reply.get('last_request') == cmd.request_id:
            if bool(reply.get('process_id')) == (cmd.action == 'start'):
                cmd.status, cmd.finished_at = 'done', now
                return
        elif reply and reply.get('version') and reply['version'] != cmd.expected_version:
            cmd.status, cmd.finished_at, cmd.error = 'failed', now, MESSAGES['stale']
            return
        if cmd.expires_at <= now:
            cmd.status, cmd.finished_at, cmd.error = 'failed', now, 'Worker 操作超时，请核对设备和进程状态'
            return
        if not reply or reply.get('busy') or reply.get('last_request') == cmd.request_id:
            return
        if cmd.action == 'stop' and await db.scalar(select(m.CrawlerTaskShard.shard_id).join(m.CrawlerTask).where(
                m.CrawlerTask.platform == 'dy', m.CrawlerTaskShard.lease_token.is_not(None)).limit(1)):
            return
    try:
        async with asyncio.timeout(10), connect() as channel:
            await channel.call('control', action=cmd.action, request_id=cmd.request_id,
                               expected_version=cmd.expected_version,
                               expires_at=cmd.expires_at.replace(tzinfo=timezone.utc).timestamp())
    except (PCError, TimeoutError):
        # The next authenticated heartbeat reconciles ambiguous acknowledgements.
        return


async def blocked(db, proxy_pool_id=None):
    if proxy_pool_id:
        return MESSAGES['conflict']
    info = await status(db)
    return info['error']


async def pause(repo, db, task, shard, reason):
    from .source_control import pause_task
    from .task_notice import enqueue
    if not task.control_requested:
        await pause_task(repo, db, task, reason, code='douyin_pc')
        enqueue(db, task, shard, 'douyin_pc')


async def probe(repo):
    from .task_store import utcnow
    try:
        async with asyncio.timeout(4):
            async with connect() as channel:
                reply = await channel.call('status')
    except (PCError, TimeoutError):
        reply = None
    async with repo.write() as db:
        beat = await db.get(m.RuntimeHeartbeat, INSTANCE)
        if reply is None:
            if beat and beat.seen_at > utcnow() - timedelta(seconds=TIMEOUT):
                beat.environment_json = json.dumps({'connecting': True})
        else:
            if not beat:
                beat = m.RuntimeHeartbeat(instance=INSTANCE, role='douyin-pc', started_at=utcnow())
                db.add(beat)
            beat.seen_at = utcnow()
            beat.environment_json = json.dumps({key: reply.get(key) for key in (
                'browser_ready', 'proxy_ready', 'busy', 'account_id', 'task_id', 'shard_id', 'version',
                'hostname', 'process_id', 'manager_pid', 'desired_running', 'last_request', 'playwright', 'browser')})
        pending = await pending_control(db)
    if pending:
        await dispatch_control(repo, reply)


async def monitor(repo):
    while True:
        start = time.monotonic()
        try:
            await probe(repo)
        except Exception:
            # A failed probe must never renew the heartbeat or kill the scheduler.
            import logging
            logging.getLogger(__name__).warning('抖音 PC 心跳检查失败')
        await asyncio.sleep(max(0, INTERVAL - (time.monotonic() - start)))


async def in_use(db, active):
    if not active:
        return False
    return bool(await db.scalar(select(m.CrawlerTask.task_id).where(
        m.CrawlerTask.task_id.in_([s.task_id for s in active]), m.CrawlerTask.platform == 'dy').limit(1)))
