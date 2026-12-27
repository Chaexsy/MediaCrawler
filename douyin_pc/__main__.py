"""Run as the signed-in Windows user. No platform credentials leave the profile."""
import argparse
import asyncio
import json
import logging
import os
import secrets
import subprocess
import sys
import time
from pathlib import Path

from websockets.asyncio.server import serve

from .manager import Manager, run_executor
from .protocol import INTERVAL, TIMEOUT, device_key

REMOTE = '/home/brand/birdie-return-home-crawler/shared/douyin-pc'
SOCKET = REMOTE + '/agent.sock'
SSH = ['ssh.exe', '-T', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes',
       '-o', 'IdentitiesOnly=yes', '-o', 'ConnectTimeout=8', '-o', 'ExitOnForwardFailure=yes',
       '-o', 'ServerAliveInterval=5', '-o', 'ServerAliveCountMax=3',
       '-i', str(Path.home() / '.ssh' / 'birdie_ecs_ed25519')]
DESTINATION = 'brand@10.101.2.39'


def pair(directory, remote=REMOTE):
    key = directory / 'device.key'
    if not key.exists():
        with key.open('xb') as output:
            output.write(secrets.token_bytes(32))
    # Never replace another device's pairing. Feed the key on stdin of the authenticated SSH channel.
    command = f'''python3 -c 'import os,pathlib,sys,hmac
os.umask(0o077)
root=pathlib.Path("{remote}")
root.mkdir(exist_ok=True, mode=0o700)
if root.is_symlink() or root.stat().st_uid != os.getuid(): sys.exit(1)
root.chmod(0o700)
path=root/"device.key"
data=sys.stdin.buffer.read()
if len(data)!=32 or path.is_symlink(): sys.exit(1)
if not path.exists():
    with path.open("xb") as f: f.write(data)
if not hmac.compare_digest(path.read_bytes(),data): sys.exit(2)
path.chmod(0o600)' '''
    subprocess.run([*SSH, DESTINATION, command], check=True, input=device_key(directory), timeout=20)


async def tunnel(port, agent, directory, socket_path=SOCKET):
    # OpenSSH leaves a stream-local socket behind on disconnect. Only remove an orphan.
    prepare = f'''python3 -c 'import os,socket,pathlib,sys
p=pathlib.Path("{socket_path}")
if p.is_symlink(): sys.exit(1)
if p.is_socket() and p.stat().st_uid==os.getuid():
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(2)
        try: s.connect(str(p))
        except ConnectionRefusedError: p.unlink()' '''
    options = dict(stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                   creationflags=subprocess.CREATE_NO_WINDOW)
    delay = 1
    while True:
        started = time.monotonic()
        child = None
        try:
            child = await asyncio.create_subprocess_exec(*SSH, DESTINATION, prepare, stdin=subprocess.DEVNULL, **options)
            async with asyncio.timeout(20):
                if await child.wait():
                    raise OSError('socket')
            # The worker owns the write end of this pipe. Even a hard stop by Task Scheduler
            # sends EOF to the remote reader and releases the forwarding socket.
            child = await asyncio.create_subprocess_exec(*SSH, '-R', f'{socket_path}:127.0.0.1:{port}',
                                                         DESTINATION, 'cat >/dev/null',
                                                         stdin=subprocess.PIPE, **options)
            while child.returncode is None:
                age = time.monotonic() - agent.last_probe
                state = 'online' if age < TIMEOUT else 'connecting'
                if isinstance(agent, Manager):
                    await agent.reconcile()
                    info = dict(desired_running=agent.state['running'], process_id=agent.child.pid if agent.running else None,
                                busy=agent.slot.locked())
                else:
                    info = agent.local_status()
                (directory / 'status.json').write_text(json.dumps(dict(state=state, pid=os.getpid(),
                    updated=time.time(), **info)), encoding='utf8')
                if agent.last_probe > started and age > TIMEOUT + INTERVAL:
                    break
                try:
                    await asyncio.wait_for(child.wait(), INTERVAL)
                except TimeoutError:
                    continue
        except OSError:
            pass
        finally:
            if child and child.returncode is None:
                child.terminate()
                await child.wait()
        if time.monotonic() - started > 60:
            delay = 1
        await asyncio.sleep(delay)
        delay = min(60, delay * 2)


async def run(directory):
    import msvcrt

    with (directory / 'worker.lock').open('a+b') as guard:
        guard.seek(0)
        try:
            msvcrt.locking(guard.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            return
        agent = Manager(directory)
        try:
            await agent.reconcile()
            async with serve(agent.handle, '127.0.0.1', 0, origins=[None], compression=None,
                             ping_interval=INTERVAL, ping_timeout=TIMEOUT - INTERVAL, close_timeout=2,
                             max_size=65536) as server:
                await tunnel(server.sockets[0].getsockname()[1], agent, directory)
        finally:
            await agent.shutdown()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--pair', action='store_true')
    parser.add_argument('--executor', action='store_true')
    root = Path(os.environ['LOCALAPPDATA']) / 'Glimmer'
    root.mkdir(exist_ok=True)
    args = parser.parse_args()
    if args.pair:
        pair(root)
    elif args.executor:
        asyncio.run(run_executor(root))
    else:
        logging.disable(logging.CRITICAL)
        try:
            asyncio.run(run(root))
        except Exception as exc:
            (root / 'status.json').write_text(json.dumps(dict(state='error', error=type(exc).__name__,
                                                              updated=time.time())), encoding='utf8')
            sys.exit(1)
