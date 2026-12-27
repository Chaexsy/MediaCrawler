"""Windows endpoint. A live authenticated connection owns exactly one profile."""
import asyncio
import json
import shutil
import time
from contextlib import suppress
from importlib.metadata import version
from pathlib import Path
from uuid import UUID

from playwright.async_api import Error as PlaywrightError
from websockets.exceptions import ConnectionClosed

from tools.browser_environment import PLAYWRIGHT_VERSION, browser_ready
from .protocol import PCError, Scope, authenticate, device_key


def profile_path(directory, account_id):
    root = directory.resolve() / 'profiles' / 'dy'
    profile = root / str(UUID(str(account_id)))
    if profile.resolve() != profile or profile.is_symlink():
        raise PCError('cleanup')
    return profile


def clean_profile(directory, account_id, generation):
    profile = profile_path(directory, account_id)
    pending = profile.with_name(f'.{profile.name}.cleanup-{UUID(generation)}')
    receipt = directory / 'receipts' / f'{profile.name}-{UUID(generation)}'
    if receipt.exists():
        return
    if pending.is_symlink() or pending.resolve() != pending:
        raise PCError('cleanup')
    if profile.exists():
        if pending.exists():
            raise PCError('cleanup')
        profile.rename(pending)
    if pending.exists():
        shutil.rmtree(pending)
    receipt.parent.mkdir(exist_ok=True)
    receipt.touch()


async def proxy_ready():
    try:
        async with asyncio.timeout(1):
            _, writer = await asyncio.open_connection('127.0.0.1', 7890)
            writer.close()
            await writer.wait_closed()
            return True
    except OSError:
        return False


class Agent:
    def __init__(self, directory, chromium):
        self.directory = directory
        self.key = device_key(directory)
        self.chromium = chromium
        self.environment = {}
        self.slot = asyncio.Lock()
        self.active = None
        self.browser = None
        self.last_lease = None
        self.browser_error_until = 0
        self.last_probe = 0

    async def status(self):
        ready = (browser_ready(self.environment) and version('playwright') == PLAYWRIGHT_VERSION and Path(self.chromium.executable_path).is_file()
                 and time.monotonic() >= self.browser_error_until)
        result = dict(browser_ready=ready, proxy_ready=await proxy_ready(), busy=self.slot.locked(),
                      playwright=self.environment.get('playwright'), browser=self.environment.get('browser'))
        if self.active:
            result.update(self.active.model_dump(mode='json', exclude={'lease'}))
        self.last_probe = time.monotonic()
        return result

    async def handle(self, ws):
        from .browser import Browser, READS

        browser = None
        request_id = None
        try:
            async with asyncio.timeout(4):
                await authenticate(ws, self.key, agent=True)
            seq = 0
            seen = set()
            async for raw in ws:
                packet = json.loads(raw)
                request_id = str(UUID(packet['id']))
                seq += 1
                if packet['seq'] != seq or request_id in seen:
                    raise PCError('protocol')
                seen.add(request_id)
                op, args = packet['op'], packet['args']
                if op == 'status' and not browser:
                    result = await self.status()
                elif op == 'cleanup' and not browser:
                    if self.slot.locked():
                        raise PCError('busy')
                    async with self.slot:
                        try:
                            await asyncio.to_thread(clean_profile, self.directory, args['account_id'], args['generation'])
                        except OSError as exc:
                            raise PCError('cleanup') from exc
                    result = {'cleaned': True}
                else:
                    scope = Scope.model_validate(packet['scope'])
                    if op == 'open' and not browser:
                        if not browser_ready(self.environment):
                            raise PCError('browser')
                        if self.slot.locked():
                            raise PCError('busy')
                        if self.last_lease == scope.lease:
                            raise PCError('protocol')
                        if not await proxy_ready():
                            raise PCError('proxy')
                        profile = profile_path(self.directory, scope.account_id)
                        if self.slot.locked():
                            raise PCError('busy')
                        await self.slot.acquire()
                        self.active, self.last_lease = scope, scope.lease
                        self.browser = browser = Browser()
                        try:
                            await browser.open(self.chromium, profile)
                        except PlaywrightError:
                            self.browser_error_until = time.monotonic() + 30
                            raise
                        result = {'ready': True}
                    elif op == 'frame' and scope == self.active and self.browser:
                        # The frame connection cannot issue input, open a browser or extend a review.
                        if args['command']['action'] != 'frame' or not self.browser.review_id:
                            raise PCError('protocol')
                        result = await self.browser.dispatch('control', args)
                    elif not browser or scope != self.active:
                        raise PCError('protocol')
                    elif scope.purpose != 'crawl' and (op in READS or op in ('short', 'image')):
                        raise PCError('protocol')
                    elif op == 'reopen' and scope.purpose == 'login':
                        await browser.close()
                        await browser.open(self.chromium, profile)
                        result = {'ready': True}
                    elif op == 'close':
                        await browser.close()
                        await ws.send(json.dumps(dict(id=request_id, data={})))
                        return
                    else:
                        result = await browser.dispatch(op, args)
                await ws.send(json.dumps(dict(id=request_id, data=result), ensure_ascii=False))
        except (ConnectionClosed, TimeoutError):
            pass
        except Exception as exc:
            code = exc.code if isinstance(exc, PCError) else 'protocol'
            if isinstance(exc, PlaywrightError):
                code = 'proxy' if 'ERR_PROXY' in str(exc) else 'browser'
            if request_id:
                with suppress(ConnectionClosed):
                    await ws.send(json.dumps(dict(id=request_id, error=code)))
        finally:
            if browser:
                try:
                    await browser.close()
                finally:
                    self.active = None
                    self.browser = None
                    self.slot.release()
