"""Bounded, in-memory matching for visible slider puzzles in the worker browser."""
import asyncio
import base64
import hashlib
from dataclasses import dataclass
from urllib.parse import urlsplit

import cv2
import numpy as np


class PuzzleUnavailable(Exception):
    pass


class PuzzleNotReady(PuzzleUnavailable):
    """The challenge may still be loading or the request may be temporarily restricted."""


@dataclass
class Match:
    distance: float
    score: float
    margin: float


def match_gap(background, piece, initial_x=0):
    """Match piece edges and alpha silhouette, rejecting ambiguous candidates."""
    bg = cv2.imdecode(np.frombuffer(background, np.uint8), cv2.IMREAD_COLOR)
    block = cv2.imdecode(np.frombuffer(piece, np.uint8), cv2.IMREAD_UNCHANGED)
    if bg is None or block is None or block.ndim != 3:
        raise PuzzleUnavailable("题图无法读取")
    h, w = block.shape[:2]
    if h < 12 or w < 12 or h >= bg.shape[0] or w >= bg.shape[1]:
        raise PuzzleUnavailable("题图尺寸不支持")
    if block.shape[2] == 4 and np.any(block[:, :, 3] < 128):
        mask = (block[:, :, 3] > 128).astype(np.uint8) * 255
        if cv2.countNonZero(mask) < h * w * 0.1:
            raise PuzzleUnavailable("拼图轮廓不完整")
        edge = cv2.morphologyEx(mask, cv2.MORPH_GRADIENT, np.ones((3, 3), np.uint8))
    else:
        gray = cv2.cvtColor(block[:, :, :3], cv2.COLOR_BGR2GRAY)
        edge = cv2.Canny(gray, 80, 180)
    edges = cv2.Canny(bg, 80, 180)
    if cv2.countNonZero(edge) < 20:
        raise PuzzleUnavailable("拼图特征不足")
    # Allow a one-pixel antialiasing difference without resizing to a fixed template.
    edges = cv2.dilate(edges, np.ones((3, 3), np.uint8))
    scores = cv2.matchTemplate(edges, edge, cv2.TM_CCORR_NORMED)
    scores = np.nan_to_num(scores, nan=-1.0, posinf=-1.0, neginf=-1.0)
    scores[:, :max(0, int(initial_x + w * 0.6))] = -1
    _, score, _, (x, y) = cv2.minMaxLoc(scores)
    scores[max(0, y - h // 2):y + h // 2 + 1, max(0, x - w // 2):x + w // 2 + 1] = -1
    runner_up = float(scores.max())
    if score < 0.55 or score - runner_up < 0.08 or x <= initial_x:
        raise PuzzleUnavailable("缺口识别置信度不足，已转人工")
    return Match(float(x - initial_x), float(score), float(score - runner_up))


def match_rotation(background, piece, center):
    """Align the inner and outer circular seam using color correlation."""
    bg = cv2.imdecode(np.frombuffer(background, np.uint8), cv2.IMREAD_COLOR)
    block = cv2.imdecode(np.frombuffer(piece, np.uint8), cv2.IMREAD_UNCHANGED)
    if bg is None or block is None or block.ndim != 3 or abs(block.shape[0] - block.shape[1]) > 3:
        raise PuzzleUnavailable("旋转题图尺寸不支持")
    block_cx, block_cy = block.shape[1] / 2, block.shape[0] / 2
    radius = min(block.shape[:2]) / 2 - 1
    if block.shape[2] == 4 and np.any(block[:, :, 3] < 128):
        mask = (block[:, :, 3] > 128).astype(np.uint8)
        points = cv2.findNonZero(mask)
        if points is None:
            raise PuzzleUnavailable("旋转拼图轮廓不完整")
        (alpha_cx, alpha_cy), radius = cv2.minEnclosingCircle(points)
        coverage = cv2.countNonZero(mask) / (np.pi * radius * radius)
        if coverage < 0.9 or abs(alpha_cx - block_cx) > 3 or abs(alpha_cy - block_cy) > 3:
            raise PuzzleUnavailable("旋转拼图的圆形轮廓无法确认")
    cx, cy = center
    if radius < 20:
        raise PuzzleUnavailable("旋转拼图的接缝位置无法确认")
    angles = np.arange(720, dtype=np.float32) * (2 * np.pi / 720)

    def ring(image, x, y, radii):
        samples = []
        for distance in radii:
            map_x = (x + distance * np.cos(angles)).reshape(1, -1)
            map_y = (y + distance * np.sin(angles)).reshape(1, -1)
            samples.append(cv2.remap(image, map_x, map_y, cv2.INTER_LINEAR)[0])
        return np.mean(samples, axis=0)

    outside = ring(bg, cx, cy, (radius + 2, radius + 3, radius + 4))
    inside = ring(block[:, :, :3], block_cx, block_cy, (radius - 2, radius - 3, radius - 4))
    # A full-height circle can clip the seam at the top and bottom of the background.
    outer_x, outer_y = cx + (radius + 4) * np.cos(angles), cy + (radius + 4) * np.sin(angles)
    visible = (outer_x >= 0) & (outer_x < bg.shape[1] - 1) & (outer_y >= 0) & (outer_y < bg.shape[0] - 1)
    if visible.mean() < 0.65:
        raise PuzzleUnavailable("旋转拼图的可见接缝不足")
    outside = outside[visible]
    outside -= outside.mean(axis=0)
    inside -= inside.mean(axis=0)
    if min(outside.std(), inside.std()) < 8:
        raise PuzzleUnavailable("旋转拼图接缝特征不足")
    scores = []
    for shift in range(720):
        candidate = np.roll(inside, shift, axis=0)[visible]
        candidate -= candidate.mean(axis=0)
        denominator = np.linalg.norm(outside) * np.linalg.norm(candidate)
        scores.append(np.sum(outside * candidate) / denominator if denominator else -1)
    scores = np.array(scores)
    best = int(scores.argmax())
    score = float(scores[best])
    # Adjacent half-degree samples describe the same candidate orientation.
    scores[(best + np.arange(-20, 21)) % 720] = -1
    margin = score - float(scores.max())
    if score < 0.65 or margin < 0.05:
        raise PuzzleUnavailable("旋转角度识别置信度不足，请人工处理")
    return Match(best / 2, score, margin)


@dataclass
class Puzzle:
    background: bytes
    piece: bytes
    background_box: dict
    piece_box: dict
    handle_box: dict
    track_box: dict
    fingerprint: str
    kind: str = "slider"

    def movement(self):
        available = self.track_box["x"] + self.track_box["width"] - self.handle_box["x"] - self.handle_box["width"]
        if available <= 3 or abs(self.handle_box["x"] - self.track_box["x"]) > 3:
            raise PuzzleUnavailable("滑块尚未复位，请人工处理")
        if self.kind == "rotation":
            center = (self.piece_box["x"] + self.piece_box["width"] / 2 - self.background_box["x"],
                      self.piece_box["y"] + self.piece_box["height"] / 2 - self.background_box["y"])
            match = match_rotation(self.background, self.piece, center)
            angle = match.distance if match.distance >= 1 else 360
            return angle / 360 * available
        initial = self.piece_box["x"] - self.background_box["x"]
        match = match_gap(self.background, self.piece, initial)
        # Images are resampled to their displayed CSS size before matching.
        distance = match.distance
        if not 3 < distance <= available + 2:
            raise PuzzleUnavailable("拼图与滑轨的坐标关系不支持")
        return distance


class XhsPuzzleAdapter:
    ROOT = '[id*="captcha"], [class*="captcha"], [id*="Captcha"], [class*="Captcha"]'
    HANDLE = '.red-captcha-slider, [role="slider"], [class*="slider-button"], [class*="slider-btn"], [class*="sliderButton"], [class*="drag-btn"], [class*="drag-button"], [class*="slider-mask"]'

    def __init__(self, page, verify_type=None):
        self.page = page
        self.verify_type = verify_type
        self.root = None
        self.images = {}

    async def find_root(self):
        for frame in self.page.frames:
            roots = frame.locator(self.ROOT)
            for index in range(min(await roots.count(), 30)):
                root = roots.nth(index)
                box = await root.bounding_box(timeout=1000)
                if box and 180 <= box["width"] <= 900 and 100 <= box["height"] <= 900:
                    if await root.locator('img, canvas, .red-captcha-background, input').count():
                        self.root = root
                        return root
        raise PuzzleNotReady("验证题尚未显示，正在等待平台加载")

    async def image(self, locator, box):
        loaded = await locator.evaluate("e => e.tagName !== 'IMG' || (e.complete && e.naturalWidth > 0)")
        if loaded is False:
            raise PuzzleNotReady("题图尚未加载")
        # Canvas export preserves transparency. A rendered screenshot is the fallback.
        data = await locator.evaluate('''e => {
          try { const c = e.tagName === 'CANVAS' ? e : document.createElement('canvas');
            if(e.tagName !== 'CANVAS') {c.width=e.naturalWidth; c.height=e.naturalHeight; c.getContext('2d').drawImage(e,0,0);}
            return c.toDataURL('image/png').split(',')[1];
          } catch { return null; }
        }''')
        if data:
            raw = base64.b64decode(data)
        else:
            raw = None
            source = await locator.get_attribute('src')
            parsed = urlsplit(source or '')
            host = parsed.hostname or ''
            if parsed.scheme == 'https' and any(host == domain or host.endswith('.' + domain)
                    for domain in ('xhscdn.com', 'xiaohongshu.com', 'rednote.com')):
                raw = self.images.get(source)
                if raw is None:
                    response = None
                    try:
                        response = await self.page.request.get(source, timeout=5000, max_redirects=0)
                        if response.status == 200 and response.headers.get('content-type', '').startswith('image/'):
                            raw = await response.body()
                            if len(raw) > 4 * 1024 * 1024:
                                raw = None
                            elif len(self.images) < 8:
                                self.images[source] = raw
                    except Exception:
                        raw = None
                    finally:
                        if response:
                            await response.dispose()
            if raw is None:
                raw = await locator.screenshot(type='png', timeout=3000)
        decoded = cv2.imdecode(np.frombuffer(raw, np.uint8), cv2.IMREAD_UNCHANGED)
        if decoded is None:
            raise PuzzleNotReady("题图尚未加载")
        resized = cv2.resize(decoded, (round(box['width']), round(box['height'])))
        return cv2.imencode('.png', resized)[1].tobytes()

    async def capture(self):
        root = await self.find_root()
        if self.verify_type == "103" or await root.locator('.mask-slider-captcha').count():
            raise PuzzleUnavailable("当前为方向判断或遮罩验证，请人工处理")
        rotation = bool(await root.locator('.rotate-captcha, #red-captcha-rotate, :scope.rotate-captcha').count())
        images = []
        locators = root.locator('img, canvas')
        for index in range(min(await locators.count(), 12)):
            element = locators.nth(index)
            box = await element.bounding_box(timeout=1000)
            if box and box['width'] >= 12 and box['height'] >= 12:
                images.append((element, box))
        images.sort(key=lambda pair: pair[1]['width'] * pair[1]['height'], reverse=True)
        if len(images) < 2:
            raise PuzzleNotReady("拼图图片尚未加载")
        background, bg_box = images[0]
        max_width, max_height = (0.95, 1.05) if rotation else (0.5, 0.85)
        pieces = [(el, b) for el, b in images[1:] if 0.04 < b['width']/bg_box['width'] < max_width
                  and 0.06 < b['height']/bg_box['height'] < max_height
                  and bg_box['y'] - 3 <= b['y'] <= bg_box['y'] + bg_box['height']]
        if len(pieces) != 1:
            raise PuzzleUnavailable("无法唯一确定拼图块，已转人工")
        handles = root.locator(self.HANDLE)
        visible = []
        for index in range(min(await handles.count(), 10)):
            handle = handles.nth(index)
            box = await handle.bounding_box(timeout=1000)
            if box and 15 <= box['width'] <= 100 and 15 <= box['height'] <= 100:
                visible.append((handle, box))
        if len(visible) != 1:
            raise PuzzleUnavailable("无法唯一确定滑块，已转人工")
        handle, handle_box = visible[0]
        track = handle.locator('xpath=ancestor::*[contains(concat(" ", normalize-space(@class), " "), " red-captcha-slider-bar ")][1]')
        if not await track.count():
            track = handle.locator('..')
        track_box = await track.bounding_box(timeout=1000)
        if not track_box or track_box['width'] < bg_box['width'] * 0.7:
            raise PuzzleUnavailable("滑轨尺寸无法确认")
        piece, piece_box = pieces[0]
        bg_bytes, piece_bytes = await self.image(background, bg_box), await self.image(piece, piece_box)
        geometry = repr((bg_box, piece_box, handle_box, track_box)).encode()
        fingerprint = hashlib.sha256(bg_bytes + piece_bytes + geometry).hexdigest()
        return Puzzle(bg_bytes, piece_bytes, bg_box, piece_box, handle_box, track_box, fingerprint,
                      kind="rotation" if rotation else "slider")

    async def signature(self):
        # Only the challenge area is sampled; ordinary search animations cannot trigger probes.
        try:
            async with asyncio.timeout(3):
                root = await self.find_root()
                return hashlib.sha256(await root.screenshot(type='png', timeout=2000)).hexdigest()
        except Exception:
            return "absent"

    async def feedback(self):
        if self.root is None or not await self.root.is_visible():
            return 'cleared'
        text = await self.root.inner_text(timeout=2000)
        if any(word in text for word in ('验证成功', '校验成功', '验证通过')):
            return 'cleared'
        if any(word in text for word in ('失败', '重试', '重新拖动', '操作过慢')):
            return 'rejected'
        return 'pending'

    async def refresh(self):
        if self.root is None:
            return False
        candidates = self.root.locator('[class*="refresh"], [aria-label*="刷新"], [title*="刷新"]')
        if await candidates.count() == 1 and await candidates.is_visible():
            await candidates.click(timeout=2000)
            self.images.clear()
            await asyncio.sleep(0.5)
            return True
        return False
