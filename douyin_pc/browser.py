"""The only network operations available to a leased Douyin PC browser."""
import asyncio
import base64
import json
import re
import time
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from uuid import UUID

import httpx
from playwright.async_api import Error as PlaywrightError, TimeoutError as PlaywrightTimeout

from tools.browser_environment import CHROMIUM_VERSION, CONTEXT_OPTIONS
from .protocol import PCError

PROXY = 'http://127.0.0.1:7890'
HOME_URL = 'https://www.douyin.com/'
QR = ('#animate_qrcode_container img, #animate_qrcode_container canvas, '
      '#login-panel-new canvas, img[alt*="二维码"], img[aria-label*="二维码"], '
      '[class*="qrcode" i] img, [class*="qrcode" i] canvas')
EXPIRED = re.compile('二维码.{0,4}(失效|过期)|刷新二维码|点击刷新|重新获取二维码')
CHALLENGE = ('#captcha-verify-image:visible, iframe[src*="captcha"]:visible, '
             '[id*="captcha"]:visible, [class*="captcha"]:visible, iframe[src*="verifycenter"]:visible')
READS = {
    'search': ('general/search/single', {'search_channel', 'enable_history', 'keyword', 'search_source',
               'query_correct_type', 'is_filter_search', 'from_group_id', 'offset', 'count',
               'need_filter_settings', 'list_type', 'search_id', 'filter_selected'}),
    'detail': ('aweme/detail', {'aweme_id'}),
    'creator': ('user/profile/other', {'sec_user_id', 'publish_video_strategy_type', 'personal_center_strategy'}),
    'posts': ('aweme/post', {'sec_user_id', 'count', 'max_cursor', 'locate_query', 'publish_video_strategy_type'}),
    'comments': ('comment/list', {'aweme_id', 'cursor', 'count', 'item_type'}),
    'replies': ('comment/list/reply', {'item_id', 'comment_id', 'cursor', 'count', 'item_type'}),
}
PATHS = {name: f'/aweme/v1/web/{path}/' for name, (path, _) in READS.items()}
PRIVATE = re.compile(r'cookie|authorization|password|passport|credential|token|sessionid|sessionkey|csrf|'
                     r'verifyticket|signature|abogus|xbogus|uifid|verifyfp|^fp$|^sid$|^auth$|^ticket$|^webid$')


def private_key(key):
    return PRIVATE.search(re.sub(r'[^a-z0-9]', '', key.lower()))


def sanitize(value):
    if isinstance(value, dict):
        return {k: sanitize(v) for k, v in value.items() if not private_key(k)}
    if isinstance(value, list):
        return [sanitize(item) for item in value]
    if isinstance(value, str) and value.startswith(('https://', 'http://', '//')):
        try:
            parts = urlsplit(value)
            if parts.username is not None:
                return ''
            query = parse_qsl(parts.query, keep_blank_values=True)
            if parts.fragment or any(private_key(k) for k, _ in query):
                return urlunsplit(parts._replace(fragment='', query=urlencode([(k, v) for k, v in query if not private_key(k)])))
        except ValueError:
            return ''
    return value


def headers_for_ecs(headers):
    return {key: headers[key] for key in ('content-type', 'retry-after', 'date') if key in headers}


def business_reply(status, headers, data):
    try:
        body = json.loads(data)
        if not isinstance(body, dict):
            raise ValueError()
        challenge = bool(body.get('verify_ticket'))
        body = sanitize(body)
    except (ValueError, UnicodeError):
        challenge = any(word in data[:10000].lower() for word in (b'captcha', b'verifycenter', '安全验证'.encode()))
        body = {'status_code': -1, 'status_msg': '无法解析平台响应'}
    if challenge:
        body['status_msg'] = '平台要求人工安全验证'
    return dict(status=status, headers=headers_for_ecs(headers), body=body)


async def image(url):
    from media_downloader.still_images import MAX_BYTES, image_url, verify_image
    if not image_url('dy', url) or urlsplit(url).scheme != 'https':
        raise PCError('protocol')
    async with httpx.AsyncClient(proxy=PROXY, trust_env=False, timeout=25, follow_redirects=False) as client:
        headers = {'Referer': HOME_URL, 'Accept': 'image/*', 'Accept-Encoding': 'identity'}
        async with client.stream('GET', url, headers=headers) as response:
            reply = dict(status=response.status_code, headers=headers_for_ecs(response.headers))
            if response.status_code != 200 or not response.headers.get('content-type', '').startswith('image/'):
                return reply
            content = bytearray()
            async for chunk in response.aiter_bytes(65536):
                if len(content) + len(chunk) > MAX_BYTES:
                    return reply
                content.extend(chunk)
            if await asyncio.to_thread(verify_image, content):
                reply['image'] = base64.b64encode(content).decode('ascii')
            return reply


async def route_request(route):
    request = route.request
    if request.resource_type == 'media' or re.search(r'\.(mp4|m3u8|m4s|webm|flv)(?:\?|$)', request.url, re.I):
        await route.abort()
    elif request.is_navigation_request() and not request.frame.parent_frame and not platform_page(request.url):
        await route.abort()
    else:
        await route.continue_()


def platform_page(url):
    parsed = urlsplit(url)
    return parsed.scheme == 'https' and parsed.hostname in ('www.douyin.com', 'douyin.com', 'login.douyin.com')


class Browser:
    def __init__(self):
        self.context = None
        self.review_id = None
        self.deadline = 0
        self.drag = None
        self.pressed = False

    async def open(self, chromium, profile):
        profile.mkdir(parents=True, exist_ok=True)
        self.context = await chromium.launch_persistent_context(
            str(profile), headless=False, proxy={'server': PROXY}, accept_downloads=False,
            args=['--window-size=1280,800'], timeout=25000, **CONTEXT_OPTIONS)
        if self.context.browser.version != CHROMIUM_VERSION:
            raise PCError('browser')
        await self.context.route('**/*', route_request)
        self.page = self.context.pages[0] if self.context.pages else await self.context.new_page()
        for extra in self.context.pages[1:]:
            await extra.close()
        self.context.on('page', lambda popup: asyncio.create_task(popup.close()))

    async def close(self):
        if self.context:
            try:
                await self.context.close()
            finally:
                self.context = None

    async def challenge(self):
        return await self.page.locator(CHALLENGE).first.is_visible() or '验证码中间页' in await self.page.title()

    async def inspect_login(self, *, qr=False):
        from tools.account_identity import ACCOUNT_LABELS

        if await self.challenge():
            return {'challenge': True}
        signed_in = await self.page.evaluate('() => localStorage.getItem("HasUserLogin") === "1"')
        if not signed_in:
            signed_in = any(item['name'] == 'LOGIN_STATUS' and item['value'] == '1'
                            for item in await self.context.cookies([HOME_URL]))
        if signed_in:
            label = self.page.locator(ACCOUNT_LABELS['dy']).first
            try:
                name = await label.text_content(timeout=2500)
            except PlaywrightTimeout:
                name = None
            return {'login': True, 'nickname': (name or '')[:255]}
        if not qr:
            return {'login': False}
        expired = self.page.get_by_text(EXPIRED).filter(visible=True).first
        if await expired.is_visible():
            return {'expired': True}
        element = self.page.locator(QR).filter(visible=True).first
        if not await element.count():
            return {}
        try:
            if not await element.evaluate('e => (e.tagName !== "IMG" || e.naturalWidth > 0) && e.clientWidth >= 80'):
                return {}
            png = await element.screenshot(type='png', scale='css', timeout=1800)
            return {'qr': base64.b64encode(png).decode('ascii')}
        except PlaywrightTimeout:
            return {}

    async def show_login(self, refresh):
        if await self.challenge():
            return {'challenge': True}
        if refresh:
            button = self.page.get_by_text(EXPIRED).filter(visible=True).first
        else:
            button = self.page.get_by_text('登录', exact=True).filter(visible=True).first
        if not await self.page.locator(QR).filter(visible=True).count() or refresh:
            try:
                await button.click(timeout=4000)
            except PlaywrightTimeout:
                pass
        return await self.inspect_login(qr=True)

    async def read(self, op, args):
        if op == 'short':
            if not re.fullmatch(r'https://v\.douyin\.com/[\w-]+/?', args['url']):
                raise PCError('protocol')
            url, params = args['url'], {}
        else:
            params = args['params']
            if set(params) - READS[op][1] or not all(type(v) in (int, str) for v in params.values()):
                raise PCError('protocol')
            url = HOME_URL.rstrip('/') + PATHS[op]
        # Playwright applies the current browser's origin-scoped session and proxy locally.
        response = await self.context.request.get(url, params=params, max_redirects=0, timeout=25000)
        try:
            if op == 'short':
                location = sanitize(response.headers.get('location', ''))
                return dict(status=response.status, headers={'location': location} if platform_page(location) else {})
            return business_reply(response.status, response.headers, await response.body())
        finally:
            await response.dispose()

    async def release_pointer(self):
        if self.pressed:
            self.pressed = False
            await self.page.mouse.up()
        if self.drag:
            await self.drag.stop()
            self.drag = None

    async def review(self, op, args):
        from api.services.browser_verification import BrowserCommand, DragFrames, KEYS

        session = str(UUID(args['session']))
        if op == 'review_start':
            self.review_id = session
            self.deadline = time.monotonic() + min(600, max(0, args['seconds']))
            return {'visible': await self.challenge()}
        if session != self.review_id or time.monotonic() >= self.deadline:
            raise PCError('protocol')
        if op in ('review_stop', 'release'):
            await self.release_pointer()
            if op == 'review_stop':
                self.review_id = None
            return {}
        cmd = BrowserCommand.model_validate(args['command'])
        if str(cmd.session_id) != session:
            raise PCError('protocol')
        if not await self.challenge():
            await self.release_pointer()
            return {'accepted': False, 'message': '当前未显示验证题面，请检查并继续'}
        if cmd.action == 'frame':
            latest = await self.drag.next_image() if self.drag else None
            if not latest:
                jpeg = await self.page.screenshot(type='jpeg', quality=90, scale='css', timeout=4000)
                latest = base64.b64encode(jpeg).decode('ascii')
            if self.review_id != session or time.monotonic() >= self.deadline or not await self.challenge():
                return {'accepted': False}
            return {'image': latest, **CONTEXT_OPTIONS['viewport']}
        if cmd.action == 'pointer':
            await self.page.mouse.move(cmd.x, cmd.y)
            if cmd.event == 'down' and not self.pressed:
                self.pressed = True
                await self.page.mouse.down()
                self.drag = DragFrames()
                await self.drag.start(self.page)
            elif cmd.event == 'up':
                await self.release_pointer()
        elif cmd.action == 'key' and cmd.key in KEYS:
            await self.page.keyboard.press(cmd.key)
        elif cmd.action == 'text':
            await self.page.keyboard.insert_text(cmd.text)
        elif cmd.action == 'wheel':
            await self.page.mouse.wheel(0, cmd.delta)
        else:
            raise PCError('protocol')
        return {'accepted': True}

    async def dispatch(self, op, args):
        try:
            if op == 'home':
                response = await self.page.goto(HOME_URL, wait_until='domcontentloaded', timeout=30000)
                return dict(status=response.status, headers=headers_for_ecs(response.headers))
            if not platform_page(self.page.url):
                raise PCError('browser')
            if op == 'login_state':
                return await self.inspect_login(qr=args.get('qr', False))
            if op == 'login_dialog':
                return await self.show_login(args.get('refresh', False))
            if op in READS or op == 'short':
                return await self.read(op, args)
            if op == 'image':
                return await image(args['url'])
            if op in ('review_start', 'review_stop', 'release', 'control'):
                return await self.review(op, args)
            if op == 'refresh' and self.review_id == args['session'] and time.monotonic() < self.deadline:
                response = await self.page.reload(wait_until='domcontentloaded', timeout=12000)
                return dict(status=response.status, headers=headers_for_ecs(response.headers))
        except (httpx.ProxyError, httpx.ConnectError):
            raise PCError('proxy') from None
        except (PlaywrightTimeout, httpx.RequestError):
            return {'network_error': True}
        except PlaywrightError as exc:
            if op in ('login_state', 'login_dialog') and 'Execution context was destroyed' in str(exc):
                return {}
            if 'ERR_PROXY' in str(exc) or 'ERR_TUNNEL' in str(exc):
                raise PCError('proxy') from None
            if 'net::' in str(exc) or 'ECONNRESET' in str(exc):
                return {'network_error': True}
            raise
        raise PCError('protocol')
