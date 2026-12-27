"""One authenticated WebSocket per shard. Never replay an ambiguous operation."""
import asyncio
import hmac
import json
import os
import secrets
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict
from websockets.exceptions import WebSocketException

PC_DIR = 'MEDIACRAWLER_DOUYIN_PC_DIR'
MAX_REPLY = 48 * 1024 * 1024
INTERVAL = 5
TIMEOUT = 20
MESSAGES = {
    'stopped': '本地 Worker 已停止，请在 Worker 管理中启动',
    'stopping': '本地 Worker 正在等待任务退出',
    'starting': '本地 Worker 正在启动',
    'stale': '操作已过期或本地状态已变化，请刷新后重试',
    'offline': '本地 PC 未连接，请检查电脑及网络后手动继续',
    'connecting': '正在建立本地 PC 通道',
    'browser': '本地 Chromium 环境不可用，请检查浏览器安装和窗口状态',
    'proxy': '本地代理异常，请检查 Mihomo HTTP 7890',
    'busy': '抖音专用 Worker 正在执行其他任务，请稍后重试',
    'device': '本地 PC 设备认证失败，请检查设备配对',
    'conflict': '抖音任务使用本地 PC 专用网络，请移除普通代理池',
    'cleanup': '本地 PC 登录目录清理失败，请关闭对应浏览器后重试',
    'protocol': '本地 PC 通道版本或任务凭证不匹配，请检查 Worker',
}


class PCError(Exception):
    def __init__(self, code='offline'):
        self.code = code if code in MESSAGES else 'protocol'
        super().__init__(MESSAGES[self.code])


class Scope(BaseModel):
    model_config = ConfigDict(extra='forbid', frozen=True)
    task_id: UUID
    shard_id: UUID
    account_id: UUID
    lease: UUID
    purpose: Literal['login', 'health', 'crawl']


def device_key(directory):
    key = (Path(directory) / 'device.key').read_bytes()
    if len(key) != 32:
        raise PCError('device')
    return key


async def authenticate(ws, key, *, agent):
    """Prove possession in both directions, with fresh challenges inside SSH."""
    nonce = secrets.token_bytes(32)
    await ws.send(nonce)
    peer = await ws.recv()
    if not isinstance(peer, bytes) or len(peer) != 32:
        raise PCError('device')
    ours, theirs = (b'pc', b'ecs') if agent else (b'ecs', b'pc')
    await ws.send(hmac.digest(key, ours + nonce + peer, 'sha256'))
    proof = await ws.recv()
    if not isinstance(proof, bytes) or not hmac.compare_digest(proof, hmac.digest(key, theirs + peer + nonce, 'sha256')):
        raise PCError('device')


class Channel:
    def __init__(self, ws, scope=None):
        self.ws = ws
        self.scope = scope.model_dump(mode='json') if scope else None
        self.lock = asyncio.Lock()
        self.sequence = 0
        self.failed = False

    async def call(self, op, **args):
        async with self.lock:
            if self.failed:
                raise PCError()
            self.sequence += 1
            request_id = str(uuid4())
            packet = dict(op=op, args=args, scope=self.scope, seq=self.sequence, id=request_id)
            try:
                async with asyncio.timeout(45):
                    await self.ws.send(json.dumps(packet, ensure_ascii=False))
                    reply = json.loads(await self.ws.recv())
                if not isinstance(reply, dict) or reply.get('id') != request_id:
                    raise PCError('protocol')
                if 'error' in reply:
                    raise PCError(reply['error'])
                return reply['data']
            except (WebSocketException, OSError, ValueError, KeyError) as exc:
                self.failed = True
                raise PCError() from exc
            except BaseException:
                self.failed = True
                raise


@asynccontextmanager
async def connect(scope=None, *, directory_env=PC_DIR):
    from websockets.asyncio.client import unix_connect

    if not os.environ.get(directory_env):
        raise PCError()
    directory = Path(os.environ[directory_env])
    try:
        key = device_key(directory)
        ws = await unix_connect(str(directory / 'agent.sock'), open_timeout=3, close_timeout=2,
                                ping_interval=INTERVAL, ping_timeout=TIMEOUT - INTERVAL,
                                max_size=MAX_REPLY, compression=None)
    except (WebSocketException, OSError) as exc:
        raise PCError() from exc
    try:
        try:
            async with asyncio.timeout(3):
                await authenticate(ws, key, agent=False)
        except (WebSocketException, OSError) as exc:
            raise PCError() from exc
        yield Channel(ws, scope)
    finally:
        await ws.close()
