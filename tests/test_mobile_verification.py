"""Offline coverage for the DingTalk handoff and the scoped mobile operator."""

import asyncio
import base64
import hashlib
import hmac
import json
import os
import re
import socket
import tempfile
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import httpx
import pytest
import uvicorn
from fastapi import WebSocketDisconnect

from api.main import WEBUI_DIR, app
from api.routers import verification as routes
from api.services import browser_verification as bridge, verification_notice as notice
from api.services.task_store import utcnow
from database import task_mapping as ctx
from tests.test_request_controls import start
from tests.test_task_queue import repo
from tools.request_guard import RequestGuard


@pytest.fixture
def robot(monkeypatch):
    monkeypatch.setenv('MEDIACRAWLER_DINGTALK_FAMILY_WEBHOOK', 'https://oapi.dingtalk.com/robot/send?access_token=fixture')
    monkeypatch.setenv('MEDIACRAWLER_DINGTALK_FAMILY_SECRET', 'test-signing-secret')
    monkeypatch.setenv('MEDIACRAWLER_VERIFICATION_ORIGIN', 'https://phone.test')
    sender = AsyncMock(return_value=httpx.Response(200, json={'errcode': 0}))
    monkeypatch.setattr(notice.httpx, 'AsyncHTTPTransport', lambda **_: httpx.MockTransport(sender))
    return sender


def ticket_from(robot):
    request = robot.await_args.args[0]
    params = request.url.params
    signature = hmac.new(b'test-signing-secret', f"{params['timestamp']}\ntest-signing-secret".encode(), hashlib.sha256)
    assert params['sign'] == base64.b64encode(signature.digest()).decode()
    body = json.loads(request.content)
    assert body['msgtype'] == 'markdown'
    text = body['markdown']['text']
    assert 'test-signing-secret' not in text and 'fixture' not in text
    return re.search(r'https://phone.test/verify#([^)]*)', text)[1]


@pytest.mark.asyncio
@pytest.mark.skipif(not (Path(WEBUI_DIR) / 'verify.html').is_file(), reason='Requires built WebUI')
async def test_mobile_asset_allowlist():
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='https://phone.test') as client:
        page = await client.get('/verify')
        assert page.headers['referrer-policy'] == 'no-referrer'
        assert "frame-ancestors 'none'" in page.headers['content-security-policy']
        resources = re.findall(r'(?:src|href)="(/verify/assets/[^"]+)"', page.text)
        assert resources and any(path.endswith('.js') for path in resources)
        for path in resources:
            response = await client.get(path)
            assert response.status_code == 200 and response.content
        for file in (Path(WEBUI_DIR) / 'assets').glob('*.js'):
            path = '/verify/assets/' + file.name
            if path not in resources:
                assert (await client.get(path)).status_code == 404


@pytest.mark.asyncio
@pytest.mark.parametrize('platform,phase', [('xhs', 'awaiting_human'), ('dy', 'awaiting_access'), ('wb', 'awaiting_human')])
async def test_one_alert_per_session_and_mobile_link_fencing(repo, monkeypatch, robot, platform, phase):
    tid, shard = await start(repo, monkeypatch, platform=platform)
    sid, event = str(uuid4()), str(uuid4())
    deadline = utcnow() + timedelta(minutes=9)
    await bridge.verification_state(phase, session_id=sid, event_id=event, deadline=deadline.isoformat())
    await asyncio.gather(notice.notify_verification(event, sid), notice.notify_verification(event, sid))
    robot.assert_awaited_once()
    ticket = ticket_from(robot)
    assert sid not in ticket and shard['lease_token'] not in ticket
    link = notice.VerificationLink.read(ticket)
    assert link.task_id == tid and link.shard_id == shard['shard_id'] and link.deadline == deadline
    assert ticket not in json.dumps(await repo.get_task(tid))
    assert ticket not in json.dumps(await repo.logs(tid), default=str)
    assert (await repo.get_task(tid))['requests_used'] == 0

    headers = {'Authorization': 'Bearer ' + ticket, 'Origin': 'https://phone.test'}
    endpoint = '/api/verification/mobile'
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='https://phone.test') as client:
        assert (await client.post(endpoint)).status_code == 410
        assert (await client.post(endpoint, headers={'Authorization': 'Bearer invalid'})).status_code == 410
        assert (await client.post(endpoint, headers={**headers, 'Origin': 'https://wrong.test'})).status_code == 403
        status = await client.post(endpoint, headers=headers)
        assert status.headers['cache-control'] == 'no-store'
        assert status.json()['verification']['phase'] == phase
        assert set(status.json()) == {'name', 'verification'}
        assert shard['lease_token'] not in status.text and shard['account_id'] not in status.text
        command = dict(session_id=sid, controller_id=str(uuid4()), action='close')
        assert (await client.post(endpoint + '/control', headers=headers, json=command)).status_code == 403
        command.update(action='attach', session_id=str(uuid4()))
        assert (await client.post(endpoint + '/control', headers=headers, json=command)).status_code == 403
        await bridge.verification_state('verified', session_id=sid)
        assert (await client.post(endpoint, headers=headers)).json()['verification']['phase'] == 'verified'
        command.update(session_id=sid)
        assert (await client.post(endpoint + '/control', headers=headers, json=command)).status_code == 409
        await bridge.verification_state(phase, event_id=str(uuid4()), session_id=sid)
        assert (await client.post(endpoint, headers=headers)).status_code == 410
        assert (await client.post(endpoint + '/control', headers=headers, json=command)).status_code == 409
    monkeypatch.setattr(notice, 'utcnow', lambda: deadline)
    with pytest.raises(ValueError, match='失效'):
        notice.VerificationLink.read(ticket)


@pytest.mark.asyncio
async def test_auxiliary_verification_link_is_read_only(repo, monkeypatch, robot):
    await start(repo, monkeypatch)
    with pytest.raises(ctx.BoundaryExit):
        await RequestGuard().check_auxiliary_status(461, {})
    ticket = ticket_from(robot)
    headers = {'Authorization': 'Bearer ' + ticket}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='https://phone.test') as client:
        result = await client.post('/api/verification/mobile', headers=headers)
        assert '账号中心' in result.json()['message'] and 'verification' not in result.json()
        command = dict(session_id=str(uuid4()), controller_id=str(uuid4()), action='attach')
        assert (await client.post('/api/verification/mobile/control', headers=headers, json=command)).status_code == 403


@pytest.mark.asyncio
async def test_dingtalk_rejection_cannot_interrupt_manual_verification(repo, monkeypatch, robot):
    tid, _ = await start(repo, monkeypatch)
    sid, event = str(uuid4()), str(uuid4())
    robot.return_value = httpx.Response(200, json={'errcode': 310000, 'errmsg': 'private diagnostic'})
    await bridge.verification_state('awaiting_access', session_id=sid, event_id=event,
                                    deadline=(utcnow() + timedelta(minutes=5)).isoformat())
    await notice.notify_verification(event, sid)
    assert (await ctx.progress('verification'))['phase'] == 'awaiting_access'
    logs = str(await repo.logs(tid))
    assert '通知发送失败' in logs and 'private diagnostic' not in logs and 'access_token' not in logs


@pytest.mark.asyncio
async def test_frame_stream_checks_origin_skips_duplicates_and_stops_on_disconnect(monkeypatch):
    command = dict(session_id=str(uuid4()), controller_id=str(uuid4()), control_version=1, action='frame')
    ws = AsyncMock()
    ws.url = SimpleNamespace(scheme='wss', netloc='phone.test')
    ws.headers = {'origin': 'https://other.test'}
    await routes.stream_frames(ws, 'task', 'shard')
    ws.accept.assert_not_awaited()
    ws.headers = {'origin': 'https://phone.test'}
    ws.receive_json.return_value = {'command': command}
    frames = AsyncMock(side_effect=[{'image': base64.b64encode(data).decode()} for data in (b'first', b'first', b'last')])
    monkeypatch.setattr(routes, 'browser_command', frames)
    monkeypatch.setattr(routes, 'get_task_repository', lambda: None)
    ws.receive_text.side_effect = ['ack', 'active', 'active', WebSocketDisconnect()]
    await routes.stream_frames(ws, 'task', 'shard')
    assert [call.args[0] for call in ws.send_bytes.await_args_list] == [b'first', b'last']
    command.update(action='check')
    await routes.stream_frames(ws, 'task', 'shard')
    assert frames.await_count == 3


@pytest.mark.asyncio
@pytest.mark.parametrize('disconnect_pressed', [False, True])
async def test_duplex_drag_keeps_input_live_when_display_stalls(disconnect_pressed):
    frame = bridge.BrowserCommand(session_id=uuid4(), controller_id=uuid4(), control_version=3, action='frame')
    incoming, replies = asyncio.Queue(), asyncio.Queue()
    full, moving, resume = asyncio.Event(), asyncio.Event(), asyncio.Event()
    gestures = []
    ws = AsyncMock()

    async def read():
        message = await incoming.get()
        if message is None:
            raise WebSocketDisconnect()
        return message

    async def dispatch(command):
        if command.action == 'frame':
            return {'image': base64.b64encode(str(ws.send_bytes.await_count).encode()).decode()}
        assert command.session_id == frame.session_id and command.controller_id == frame.controller_id
        assert command.control_version == 3 and command.action == 'pointer'
        gestures.append((command.event, command.x))
        if command.sequence == 2:
            moving.set()
            await resume.wait()
        return {'accepted': True}

    def send_frame(_):
        if ws.send_bytes.await_count == 3:
            full.set()

    def pointer(sequence, event):
        incoming.put_nowait(json.dumps(dict(sequence=sequence, event=event, x=sequence * 10, y=20)))

    ws.receive_text.side_effect = read
    ws.send_json.side_effect = replies.put
    ws.send_bytes.side_effect = send_frame
    stream = asyncio.create_task(routes.interactive_stream(ws, frame, dispatch))
    try:
        async with asyncio.timeout(3):
            assert await replies.get() == {'stream': 2}
            pointer(1, 'down')
            assert (await replies.get())['applied'] == 1
            await full.wait()  # deliberately withhold all frame acknowledgements
            pointer(2, 'move')
            await moving.wait()
            for seq in range(3, 7):
                pointer(seq, 'move')
            if not disconnect_pressed:
                pointer(7, 'up')
            while not incoming.empty():
                await asyncio.sleep(0)
            resume.set()
            assert (await replies.get())['applied'] == 2
            assert (await replies.get())['applied'] == (6 if disconnect_pressed else 7)
            incoming.put_nowait(None)
            with pytest.raises(WebSocketDisconnect):
                await stream
        assert ws.send_bytes.await_count == 3
        expected = [('down', 10), ('move', 20)]
        assert gestures == expected + ([('move', 60), ('up', 60)] if disconnect_pressed else [('up', 70)])
    finally:
        stream.cancel()
        await asyncio.gather(stream, return_exceptions=True)


def test_stream_pointer_cannot_change_controller_or_invoke_other_actions():
    frame = bridge.BrowserCommand(session_id=uuid4(), controller_id=uuid4(), control_version=2, action='frame')
    point = dict(event='move', sequence=4, x=50, y=40)
    for extra in ({'controller_id': str(uuid4())}, {'action': 'check'}, {'event': 'key'}, {'y': 800}, {'x': -1}):
        with pytest.raises(ValueError):
            routes.pointer_command(json.dumps({**point, **extra}), frame)


@pytest.mark.asyncio
async def test_stream_rechecks_lease_and_pause_for_each_frame_and_move(repo, monkeypatch):
    tid, shard = await start(repo, monkeypatch)
    await bridge.check_stream_lease()
    await repo.action(tid, 'pause')
    with pytest.raises(ctx.BoundaryExit) as controlled:
        await bridge.check_stream_lease()
    assert controlled.value.outcome == 'controlled'
    await repo.finish(shard['lease_token'], 'interrupted')
    with pytest.raises(ctx.BoundaryExit) as lost:
        await bridge.check_stream_lease()
    assert lost.value.outcome == 'lost'


@pytest.mark.asyncio
async def test_screenshot_does_not_block_input_or_survive_takeover(monkeypatch):
    monkeypatch.setattr(ctx, 'boundary', AsyncMock())
    page = MagicMock(mouse=AsyncMock())
    started, finish = asyncio.Event(), asyncio.Event()

    async def screenshot(**kwargs):
        assert kwargs['quality'] == 90 and kwargs['scale'] == 'css'
        started.set()
        await finish.wait()
        return b'old-screen'

    page.screenshot = screenshot
    panel = bridge.BrowserVerification(page, AsyncMock())
    owner = uuid4()

    async def rpc(action, controller=owner, **kwargs):
        command = bridge.BrowserCommand(session_id=panel.session_id, controller_id=controller,
            action=action, control_version=panel.control_version, sequence=1, **kwargs)
        reader = AsyncMock()
        reader.readline.return_value = command.model_dump_json().encode()
        writer = MagicMock(drain=AsyncMock(), wait_closed=AsyncMock())
        await panel.handle(reader, writer)
        return json.loads(writer.write.call_args.args[0])

    assert (await rpc('attach'))['ok']
    capture = asyncio.create_task(rpc('frame'))
    await asyncio.wait_for(started.wait(), 1)
    try:
        assert (await asyncio.wait_for(rpc('pointer', event='down', x=72, y=91), 1))['ok']
        assert (await asyncio.wait_for(rpc('takeover', uuid4()), 1))['ok']
    finally:
        finish.set()
    assert (await capture)['conflict']['code'] == 'controller_replaced'
    page.mouse.up.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != 'posix' or not (Path(WEBUI_DIR) / 'verify.html').is_file(),
                    reason='Requires the built WebUI and the ECS Unix socket transport')
async def test_mobile_browser_handoff(repo, monkeypatch, robot, request):
    """Drive a local input surface through the actual Worker and a phone-sized browser."""
    from playwright.async_api import async_playwright

    await start(repo, monkeypatch)
    sockets = tempfile.TemporaryDirectory(prefix='phone-')
    request.addfinalizer(sockets.cleanup)
    monkeypatch.setenv('MEDIACRAWLER_TASK_QR_DIR', sockets.name)
    listener = socket.socket()
    listener.bind(('127.0.0.1', 0))
    origin = 'http://127.0.0.1:' + str(listener.getsockname()[1])
    server = uvicorn.Server(uvicorn.Config(app, lifespan='off', log_level='error', access_log=False))
    serving = asyncio.create_task(server.serve(sockets=[listener]))
    try:
        async with asyncio.timeout(5):
            while not server.started:
                await asyncio.sleep(0.02)
        async with async_playwright() as pw:
            browser = await pw.chromium.launch(headless=True)
            remote = await browser.new_page()
            await remote.set_content('''<p>Input surface</p><script>
              window.points = []
              window.drag = []
              document.onpointermove = event => {
                if (event.buttons) {
                  drag.push(event.clientX)
                  document.querySelector('p').style.transform = `translateX(${event.clientX}px)`
                }
              }
              document.onpointerup = event => {
                points.push([event.clientX, event.clientY])
                document.querySelector('p').textContent = String(points.length)
              }
            </script>''')
            panel = bridge.BrowserVerification(remote, AsyncMock(return_value={'items': []}))
            running = asyncio.create_task(panel.run(None))
            try:
                async with asyncio.timeout(5):
                    while not robot.await_count:
                        if running.done():
                            await running
                        await asyncio.sleep(0.03)
                url = origin + '/verify#' + ticket_from(robot)
                phone = await browser.new_page(viewport={'width': 390, 'height': 844},
                                               has_touch=True, is_mobile=True, device_scale_factor=3)
                phone.set_default_timeout(5000)
                sent = []
                phone.on('websocket', lambda ws: ws.on('framesent', lambda message: sent.append(message)))
                await phone.goto(url)
                screen = phone.locator('.verification-screen')
                image = screen.locator('img')
                await image.wait_for()
                assert (await image.get_attribute('src')).startswith('blob:')
                await phone.get_by_label('放大画面').tap()
                await phone.get_by_role('button', name='移动画面').tap()
                box = await screen.bounding_box()
                await phone.mouse.move(box['x'] + 180, box['y'] + 120)
                await phone.mouse.down()
                await phone.mouse.move(box['x'] + 145, box['y'] + 95, steps=4)
                await phone.mouse.up()
                await phone.get_by_role('button', name='返回操作').tap()
                rect = await image.bounding_box()
                x, y = round(box['x'] + 97), round(box['y'] + 64)
                await phone.touchscreen.tap(x, y)
                await remote.wait_for_function('points.length === 1', timeout=3000)
                actual = await remote.evaluate('points[0]')
                expected = [(x - rect['x']) * 1280 / rect['width'], (y - rect['y']) * 800 / rect['height']]
                assert actual == pytest.approx(expected, abs=1)
                await phone.mouse.move(x, y)
                await phone.mouse.down()
                await phone.mouse.move(x + 120, y + 24, steps=24)
                await phone.mouse.up()
                await remote.wait_for_function('points.length === 2', timeout=3000)
                finish = [(x + 120 - rect['x']) * 1280 / rect['width'], (y + 24 - rect['y']) * 800 / rect['height']]
                assert await remote.evaluate('points[1]') == pytest.approx(finish, abs=1)
                assert await remote.evaluate('drag.length') > 1
                assert any('"event":"move"' in item for item in sent)
                async with asyncio.timeout(2):
                    while panel.pressed or panel.drag_frames.session is not None:
                        await asyncio.sleep(0.02)
                await phone.set_viewport_size({'width': 844, 'height': 390})
                box = await screen.bounding_box()
                assert box['y'] + box['height'] <= 390

                backup = await browser.new_page(viewport={'width': 320, 'height': 667}, has_touch=True, is_mobile=True)
                backup.set_default_timeout(5000)
                await backup.add_init_script('window.WebSocket = undefined')
                await backup.goto(url)
                await backup.get_by_role('button', name='在此窗口接管').tap()
                fallback = backup.locator('.verification-screen img')
                await fallback.wait_for()
                assert (await fallback.get_attribute('src')).startswith('data:image/jpeg;')
                await phone.get_by_role('button', name='在此窗口接管').wait_for()
                # Coming back from the platform app must not repeat the old takeover request.
                await backup.evaluate("window.dispatchEvent(new PageTransitionEvent('pagehide', {persisted:true}))")
                async with asyncio.timeout(3):
                    while panel.controller:
                        await asyncio.sleep(0.03)
                await backup.evaluate("window.dispatchEvent(new PageTransitionEvent('pageshow', {persisted:true}))")
                async with asyncio.timeout(3):
                    while not panel.controller:
                        await asyncio.sleep(0.03)
                await backup.get_by_role('button', name='检查并继续').tap()
                await asyncio.wait_for(running, 5)
                await backup.get_by_text('原采集请求已恢复，正在继续原任务。可以关闭窗口。').wait_for()
                panel.check_access.assert_awaited_once()
                robot.assert_awaited_once()
            finally:
                running.cancel()
                await asyncio.gather(running, return_exceptions=True)
                await browser.close()
    finally:
        server.should_exit = True
        await serving
