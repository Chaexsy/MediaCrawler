"""The signed-in user's supervisor keeps SSH and cleanup available when execution is off."""
import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from contextlib import asynccontextmanager, suppress
from uuid import UUID, uuid4

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import WebSocketException

from .agent import Agent, clean_profile, proxy_ready
from .protocol import MAX_REPLY, Channel, PCError, authenticate, device_key


async def run_executor(directory):
    from playwright.async_api import async_playwright
    from tools.browser_environment import diagnose

    environment = await diagnose()
    async with async_playwright() as playwright:
        agent = Agent(directory, playwright.chromium)
        agent.environment = environment
        async with serve(agent.handle, '127.0.0.1', 0, origins=[None], compression=None,
                         max_size=65536, close_timeout=2) as server:
            print(server.sockets[0].getsockname()[1], flush=True)
            # EOF also closes the executor if the supervisor exits unexpectedly.
            await asyncio.to_thread(sys.stdin.buffer.read, 1)


class Manager:
    def __init__(self, directory):
        self.directory = directory
        self.key = device_key(directory)
        self.file = directory / 'executor.json'
        self.state = json.loads(self.file.read_text('utf8')) if self.file.exists() else {'running': True}
        self.version = str(uuid4())
        self.last_probe = 0
        self.slot = asyncio.Lock()
        self.lifecycle = asyncio.Lock()
        self.child = None
        self.port = None
        self.next_retry = 0

    @property
    def running(self):
        return self.child is not None and self.child.returncode is None and self.port is not None

    async def reconcile(self):
        async with self.lifecycle:
            if self.running or not self.state['running'] or time.monotonic() < self.next_retry:
                return
            self.next_retry = time.monotonic() + 30
            python = os.path.join(os.path.dirname(sys.executable), 'python.exe') if os.name == 'nt' else sys.executable
            self.port = None
            try:
                self.child = await asyncio.create_subprocess_exec(
                    python, '-m', 'douyin_pc', '--executor', stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL, creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))
                self.port = int(await asyncio.wait_for(self.child.stdout.readline(), 30))
            except (OSError, TimeoutError, ValueError):
                await self.shutdown()

    async def shutdown(self):
        if self.child and self.child.returncode is None:
            self.child.stdin.close()
            try:
                await asyncio.wait_for(self.child.wait(), 8)
            except TimeoutError:
                self.child.kill()
                await self.child.wait()
        self.port = self.child = None

    @asynccontextmanager
    async def executor(self):
        if not self.running:
            raise PCError('stopped')
        async with connect(f'ws://127.0.0.1:{self.port}', proxy=None, compression=None,
                           open_timeout=2, close_timeout=2, max_size=MAX_REPLY) as ws:
            async with asyncio.timeout(3):
                await authenticate(ws, self.key, agent=False)
            yield ws

    async def status(self):
        self.last_probe = time.monotonic()
        if self.running:
            async with self.executor() as ws:
                result = await Channel(ws).call('status')
            result['busy'] = result['busy'] or self.slot.locked()
        else:
            result = dict(browser_ready=False, proxy_ready=await proxy_ready(), busy=self.slot.locked())
        return dict(**result, version=self.version, hostname=socket.gethostname(),
                    manager_pid=os.getpid(), process_id=self.child.pid if self.running else None,
                    desired_running=self.state['running'], last_request=self.state.get('request_id'))

    async def control(self, *, action, request_id, expected_version, expires_at):
        request_id = str(UUID(request_id))
        async with self.lifecycle:
            if action not in ('start', 'stop'):
                raise PCError('protocol')
            if self.state.get('request_id') == request_id:
                if self.state['running'] != (action == 'start'):
                    raise PCError('stale')
                return {'accepted': True}
            if expected_version != self.version or not time.time() < expires_at <= time.time() + 150:
                raise PCError('stale')
            if self.slot.locked():
                raise PCError('busy')
            state = {'running': action == 'start', 'request_id': request_id}
            pending = self.file.with_suffix('.tmp')
            pending.write_text(json.dumps(state), 'utf8')
            pending.replace(self.file)
            self.state, self.version = state, str(uuid4())
            self.next_retry = 0
            if not state['running']:
                await self.shutdown()
        return {'accepted': True}

    async def relay(self, ws, raw):
        async def forward(source, destination):
            async for packet in source:
                await destination.send(packet)

        async with self.executor() as worker:
            await worker.send(raw)
            # Closing either side releases the slot, even while its peer is idle.
            streams = [asyncio.create_task(forward(ws, worker)), asyncio.create_task(forward(worker, ws))]
            try:
                await asyncio.wait(streams, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for stream in streams:
                    stream.cancel()
                await asyncio.gather(*streams, return_exceptions=True)

    async def handle(self, ws):
        request_id = None
        try:
            async with asyncio.timeout(5):
                await authenticate(ws, self.key, agent=True)
                raw = await ws.recv()
            packet = json.loads(raw)
            request_id = str(UUID(packet['id']))
            op, args = packet['op'], packet['args']
            if packet['seq'] != 1:
                raise PCError('protocol')
            if packet.get('scope'):
                if op == 'frame':
                    return await self.relay(ws, raw)
                if op != 'open' or not self.state['running'] or self.lifecycle.locked():
                    raise PCError('stopped')
                if self.slot.locked():
                    raise PCError('busy')
                async with self.slot:
                    return await self.relay(ws, raw)
            if op == 'status':
                result = await self.status()
            elif op == 'control':
                result = await self.control(**args)
            elif op == 'cleanup':
                if self.slot.locked():
                    raise PCError('busy')
                async with self.slot:
                    await asyncio.to_thread(clean_profile, self.directory, args['account_id'], args['generation'])
                result = {'cleaned': True}
            else:
                raise PCError('protocol')
            await ws.send(json.dumps(dict(id=request_id, data=result)))
        except WebSocketException:
            return
        except (PCError, OSError, ValueError, KeyError, TypeError, TimeoutError) as exc:
            code = exc.code if isinstance(exc, PCError) else 'protocol'
            if request_id:
                with suppress(WebSocketException):
                    await ws.send(json.dumps(dict(id=request_id, error=code)))
