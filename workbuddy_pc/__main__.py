"""A separate signed-in PC service. Only manifest IDs can be used to read media."""
import argparse
import asyncio
import base64
import json
import logging
import os
from pathlib import Path
import time
from uuid import UUID

from websockets.asyncio.server import serve

from douyin_pc.__main__ import pair, tunnel
from douyin_pc.protocol import authenticate, device_key
from .scanner import Scan

REMOTE = '/home/brand/birdie-return-home-crawler/shared/workbuddy-pc'


class Device:
    def __init__(self, directory):
        self.directory = directory
        self.key = device_key(directory)
        self.snapshot = Scan(directory)
        self.batch = None
        self.scanning = None
        self.last_probe = 0
        self.active = False

    def local_status(self):
        return dict(desired_running=self.active, busy=bool(self.scanning and not self.scanning.done()),
                    current=self.snapshot.current, directories=self.snapshot.directories())

    async def dispatch(self, op, **args):
        self.last_probe = time.monotonic()
        if op == 'status':
            self.active = args['enabled']
            return self.local_status()
        batch = str(UUID(args['batch']))
        if not self.active:
            raise ValueError('stopped')
        if op == 'scan':
            if self.batch != batch:
                if self.scanning and not self.scanning.done():
                    return {'busy': True}
                self.batch = batch
                self.snapshot = Scan(self.directory)
                self.scanning = asyncio.create_task(asyncio.to_thread(self.snapshot.scan, args.get('start'), args.get('end')))
            if not self.scanning.done():
                return {'busy': True}
            if self.scanning.exception():
                self.batch = None
                raise ValueError('scan')
            return dict(total=len(self.snapshot.entries), errors=self.snapshot.errors[:30])
        if self.batch != batch or not self.scanning.done():
            raise ValueError('stale')
        if op == 'item':
            return self.snapshot.entries[args['index']]
        if op == 'chunk':
            try:
                chunk = await asyncio.to_thread(self.snapshot.read, args['sha256'], args['offset'])
            except (OSError, ValueError):
                # A local file can disappear after scanning. Keep the channel available to other posts.
                return None
            return base64.b64encode(chunk).decode('ascii')
        if op == 'commit':
            self.snapshot.commit(batch)
            return True
        raise ValueError('protocol')

    async def handle(self, ws):
        async with asyncio.timeout(5):
            await authenticate(ws, self.key, agent=True)
        sequence = 0
        async for data in ws:
            request = json.loads(data)
            sequence += 1
            if request['seq'] != sequence or request.get('scope'):
                return
            reply = {'id': request['id']}
            try:
                reply['data'] = await self.dispatch(request['op'], **request['args'])
            except (OSError, ValueError, KeyError, IndexError):
                reply['error'] = 'protocol'
            await ws.send(json.dumps(reply, ensure_ascii=False))


async def run(directory):
    import msvcrt

    with (directory / 'worker.lock').open('a+b') as lock:
        lock.seek(0)
        try:
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            return
        device = Device(directory)
        async with serve(device.handle, '127.0.0.1', 0, origins=[None], compression=None, max_size=16384) as server:
            await tunnel(server.sockets[0].getsockname()[1], device, directory, REMOTE + '/agent.sock')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--pair', action='store_true')
    directory = Path(os.environ['LOCALAPPDATA']) / 'Glimmer' / 'workbuddy'
    directory.mkdir(exist_ok=True, parents=True)
    if parser.parse_args().pair:
        pair(directory, REMOTE)
    else:
        logging.disable(logging.CRITICAL)
        asyncio.run(run(directory))
