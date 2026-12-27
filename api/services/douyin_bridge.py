"""ECS holds the lease, admission ledger, archive, deduplication and object store."""
import asyncio
import base64
import os
import time
from contextlib import AsyncExitStack, suppress
from pathlib import Path
from urllib.parse import urlsplit

import httpx

from database import task_mapping as ctx
from douyin_pc.browser import PATHS
from douyin_pc.protocol import PCError, Scope, connect
from media_platform.douyin.client import DouYinClient
from media_platform.douyin.exception import LoginError
from tools.crawler_util import show_qrcode
from tools.request_guard import RequestGuard
from . import account_risk
from .browser_verification import BrowserVerification
from .task_store import get_task_repository, report


class RemoteBrowser:
    def __init__(self, channel):
        self.channel = channel
        self.frames = AsyncExitStack()
        self.frame_channel = None

    async def start_frames(self):
        scope = Scope.model_validate(self.channel.scope)
        self.frame_channel = await self.frames.enter_async_context(connect(scope))

    async def close_frames(self):
        self.frame_channel = None
        await self.frames.aclose()

    async def request(self, op, **args):
        result = await self.channel.call(op, **args)
        if result.get('network_error'):
            raise httpx.ReadTimeout('抖音本地 PC 平台访问超时')
        return result

    async def read(self, method, url, params):
        parsed = urlsplit(url)
        if method != 'GET' or parsed.scheme != 'https':
            raise PCError('protocol')
        if parsed.netloc == 'v.douyin.com':
            reply = await self.request('short', url=url)
        else:
            op = next((name for name, path in PATHS.items() if path == parsed.path), None)
            if not op or parsed.netloc != 'www.douyin.com':
                raise PCError('protocol')
            reply = await self.request(op, params=params)
        return httpx.Response(reply['status'], headers=reply['headers'], json=reply.get('body'),
                              request=httpx.Request('GET', url.split('?')[0]))

    async def image(self, request):
        reply = await self.request('image', url=str(request.url))
        return httpx.Response(reply['status'], headers=reply['headers'], request=request,
                              content=base64.b64decode(reply.get('image', ''), validate=True))


class PCClient(DouYinClient):
    """Reuse pagination and response validation. The ECS process has no browser session."""
    def __init__(self, pc):
        super().__init__(headers={}, playwright_page=None, cookie_dict={})
        self.pc = self.request_guard.pc = pc

    async def get(self, uri, params=None, headers=None):
        return await self.request('GET', self._host + uri, params=params or {})

    async def get_video_by_id(self, aweme_id):
        result = await self.get(PATHS['detail'], {'aweme_id': aweme_id})
        return result['aweme_detail']


async def confirm_manually(pc, guard, account_id):
    event = await guard.record('verification', '抖音登录页面要求人工验证', retain_session=True)
    await ctx.checkpoint('verification', account_id=account_id, risk_event_id=event)

    async def check():
        token = account_risk.reviewing_request.set(event)
        try:
            await guard.before_request('dy', 'login')
            result = await pc.request('login_state')
            await guard.received()
            if not result.get('login'):
                return False
            await account_risk.resolve(get_task_repository(), account_id, '人工操作后已核验登录成功', event_id=event)
            return result
        finally:
            account_risk.reviewing_request.reset(token)

    return await BrowserVerification(None, check, pc=pc, operation='登录状态').run(None)


async def check_profile(pc, guard):
    await guard.before_request('dy', 'navigation')
    home = await pc.request('home')
    if home['status'] not in (461, 471):
        await guard.check_auxiliary_status(home['status'], home['headers'])
        if home['status'] >= 400:
            raise httpx.RequestError('平台首页暂时不可用')
        await guard.before_request('dy', 'login')
        state = await pc.request('login_state')
    else:
        state = {'challenge': True}
    await guard.received()
    return state


async def verify_persistence(pc, guard, account_id, signed_in):
    async with ctx.ownership() as (db, task, shard):
        report(db, task, '手机确认成功，正在重启本地浏览器复核登录状态', 'login', shard=shard.shard_id)
    await pc.request('reopen')
    result = await check_profile(pc, guard)
    if result.get('challenge'):
        result = await confirm_manually(pc, guard, account_id)
    if not result.get('login'):
        raise ctx.BoundaryExit('awaiting_login')
    async with ctx.ownership() as (db, task, shard):
        report(db, task, '本地 Chromium 重启后登录状态有效', 'login', shard=shard.shard_id)
    return result.get('nickname') or signed_in.get('nickname')


async def login(pc, account_id, *, first_login=False):
    guard = RequestGuard()
    state = await check_profile(pc, guard)
    if state.get('login'):
        return await ctx.login_state(True, nickname=state.get('nickname'))
    await ctx.login_state(False)
    path = Path(os.environ['MEDIACRAWLER_QR_CODE_PATH'])
    previous = None
    deadline = time.monotonic() + 180
    refresh_after = 0
    opened = False
    while time.monotonic() < deadline:
        await ctx.boundary()
        if state.get('challenge'):
            path.unlink(missing_ok=True)
            state = await confirm_manually(pc, guard, account_id)
        if state.get('login'):
            path.unlink(missing_ok=True)
            nickname = state.get('nickname')
            if first_login:
                nickname = await verify_persistence(pc, guard, account_id, state)
            return await ctx.login_state(True, nickname=nickname, interactive=True)
        if state.get('expired'):
            path.unlink(missing_ok=True)
            previous = None
        retry_dialog = not previous and not state.get('qr') and time.monotonic() >= refresh_after
        if not opened or retry_dialog:
            await guard.before_request('dy', 'login')
            state = await pc.request('login_dialog', refresh=bool(state.get('expired')))
            await guard.received()
            opened = True
            refresh_after = time.monotonic() + 20
        if state.get('qr') and state['qr'] != previous:
            await asyncio.to_thread(show_qrcode, state['qr'])
            previous = state['qr']
        if not state.get('login') and not state.get('challenge'):
            await asyncio.sleep(1.5)
            # DOM snapshots do not send a platform request.
            state = await pc.request('login_state', qr=True)
    raise LoginError('QR not confirmed within deadline' if previous else '二维码未加载')


async def run_shard(crawler, task, shard, account):
    scope = Scope(task_id=task.task_id, shard_id=shard.shard_id, account_id=shard.account_id,
                  lease=shard.lease_token, purpose=task.purpose)
    await ctx.boundary()
    async with connect(scope) as channel:
        await channel.call('open')
        try:
            pc = RemoteBrowser(channel)
            first_login = task.purpose == 'login' and not account.last_login_at
            if not await login(pc, shard.account_id, first_login=first_login):
                crawler.dy_client = PCClient(pc)
                await crawler.collect()
        finally:
            with suppress(PCError):
                await channel.call('close')
