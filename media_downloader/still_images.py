"""Select static images from platform fields. Never construct a frame URL from a file ID."""
import asyncio
import io
import re
from urllib.parse import urlsplit

import httpx
from PIL import Image, UnidentifiedImageError

from tools.httpx_util import make_async_client
from tools.request_guard import interruptible_wait
from .types import MediaFatalError

MAX_BYTES = 32 * 1024 * 1024
FORMATS = {"JPEG": "jpg", "PNG": "png", "WEBP": "webp", "GIF": "gif", "AVIF": "avif"}
IMAGE_HOSTS = {
    "xhs": ("xhscdn.com", "xiaohongshu.com", "rednote.com"),
    "dy": ("douyinpic.com", "douyincdn.com", "byteimg.com", "bytedance.com", "pstatp.com", "douyin.com"),
    "wb": ("sinaimg.cn", "sinaimg.com", "weibo.com", "weibocdn.com"),
}


def image_url(platform, value):
    try:
        parsed = urlsplit(value)
        host = parsed.hostname or ""
        if (parsed.scheme not in ("https", "http") or parsed.username or parsed.password
                or parsed.port not in (None, 80, 443) or "video" in host
                or re.search(r"\.(mp4|m4v|mov|flv|webm|m3u8|m4s|ts|mpd)(?:$|/)", parsed.path, re.I)):
            return False
        return any(host == root or host.endswith("." + root) for root in IMAGE_HOSTS[platform])
    except ValueError:
        return False


def urls(value):
    if isinstance(value, str):
        yield "https:" + value if value.startswith("//") else value
    elif isinstance(value, list):
        for item in value:
            yield from urls(item)
    elif isinstance(value, dict):
        for key in ("url_original", "original_url", "original", "large", "url_default", "url", "url_list"):
            yield from urls(value.get(key))


def image_plan(platform, raw):
    """One ordered group of alternatives per static picture, or one group for a video."""
    if platform == "wb":
        from media_platform.weibo.media import media_source_mblog
        raw = media_source_mblog(raw)
    video = raw.get("page_info" if platform == "wb" else "video")
    video = video if isinstance(video, dict) else {}
    images = raw.get({"xhs": "image_list", "dy": "images", "wb": "pics"}[platform]) or []
    if not isinstance(images, list):
        images = []
    if platform == "wb" and not images and isinstance(raw.get("pic_infos"), dict):
        images = [raw["pic_infos"].get(key) for key in raw.get("pic_ids") or raw["pic_infos"]]
    is_video = {"xhs": raw.get("type") == "video", "dy": not images,
                "wb": video.get("type") == "video" or bool(video.get("media_info"))}[platform]
    groups = []
    if not is_video:
        groups = [[("image", image)] for image in images]
    else:
        choices = []
        for container in (raw, video, video.get("media"), video.get("media_info"), video.get("consumer")):
            if isinstance(container, dict):
                choices.extend(("first_frame", container.get(key)) for key in (
                    "first_frame_url", "first_frame", "first_frame_image", "first_frame_pic", "firstFrameUrl"))
        choices.extend(("cover", video.get(key)) for key in ("raw_cover", "origin_cover", "cover", "page_pic"))
        choices.extend([("cover", raw.get("cover")), ("cover", images[0] if images else None)])
        groups.append(choices)
    plan = []
    for group in groups:
        options = {}
        for role, candidate in group:
            for url in urls(candidate):
                if image_url(platform, url):
                    options.setdefault(url, role)
        plan.append([[role, url] for url, role in options.items()])
    return plan


def verify_image(data):
    try:
        with Image.open(io.BytesIO(data)) as img:
            suffix = FORMATS.get(img.format)
            if not suffix or getattr(img, "is_animated", False):
                return None
            img.verify()
            return suffix
    except (UnidentifiedImageError, Image.DecompressionBombError, OSError, SyntaxError, ValueError):
        return None


async def fetch_image(downloader, options):
    headers = {**downloader.extra_headers, "Accept": "image/*", "Accept-Encoding": "identity"}
    unavailable = False
    async with make_async_client(proxy=downloader.proxy, timeout=30, trust_env=False) as client:
        for role, url in options:
            for attempt in range(3):
                try:
                    async with downloader._stream(client, url, headers, images_only=True) as response:
                        if response.status_code in (502, 503, 504):
                            raise httpx.ReadError("image temporarily unavailable")
                        mime = response.headers.get("content-type", "").split(";")[0].lower()
                        if response.status_code != 200 or not mime.startswith("image/"):
                            break
                        data = bytearray()
                        async for chunk in response.aiter_bytes(65536):
                            if len(data) + len(chunk) > MAX_BYTES:
                                raise MediaFatalError("图片过大")
                            data.extend(chunk)
                        suffix = await asyncio.to_thread(verify_image, data)
                        if suffix:
                            return role, bytes(data), suffix
                        break
                except MediaFatalError:
                    break
                except httpx.RequestError:
                    if attempt == 2:
                        unavailable = True
                        break
                    await interruptible_wait((5, 15)[attempt])
    if unavailable:
        raise httpx.ReadError("图片下载重试失败")
    return None
