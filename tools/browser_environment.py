"""Native browser configuration and local, credential-free runtime diagnostics."""
import os
import platform
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

import config

ENVIRONMENT_VERSION = "20261213-native-2"
PLAYWRIGHT_VERSION = "1.65.3"
CHROMIUM_VERSION = "159.0.8154.6"
MANAGED_PLATFORMS = ("xhs", "dy", "wb")
VIEWPORT = {"width": 1280, "height": 800}
CONTEXT_OPTIONS = dict(viewport=VIEWPORT, screen=VIEWPORT, device_scale_factor=1,
                       locale="zh-CN", timezone_id="Asia/Shanghai")


def browser_ready(environment):
    """Legacy workers have no snapshot. A failed diagnostic must never be ignored."""
    if environment is None:
        return True
    if not isinstance(environment, dict) or environment.get("error"):
        return False
    checks = environment.get("checks")
    if not isinstance(checks, dict) or not all(checks.get(key) is True for key in ("browser_start", "version", "chromium")):
        return False
    if environment.get("playwright", PLAYWRIGHT_VERSION) != PLAYWRIGHT_VERSION or environment.get("browser", CHROMIUM_VERSION) != CHROMIUM_VERSION:
        return False
    return all(checks.get(key, True) is True for key in ("viewport", "screen", "scale", "language", "timezone"))


async def launch_browser(chromium, proxy=None):
    options = dict(headless=False, proxy=proxy, args=["--window-size=1280,800"])
    if config.SAVE_LOGIN_STATE:
        directory = os.path.join(os.getcwd(), "browser_data", config.USER_DATA_DIR % config.PLATFORM)
        return await chromium.launch_persistent_context(directory, accept_downloads=True,
                                                       **options, **CONTEXT_OPTIONS)
    browser = await chromium.launch(**options)
    return await browser.new_context(**CONTEXT_OPTIONS)


async def browser_metadata(page):
    return await page.evaluate("""() => ({
      userAgent: navigator.userAgent, platform: navigator.platform,
      language: navigator.language, languages: navigator.languages,
      hardwareConcurrency: navigator.hardwareConcurrency, deviceMemory: navigator.deviceMemory,
      cookieEnabled: navigator.cookieEnabled, onLine: navigator.onLine,
      screenWidth: screen.width, screenHeight: screen.height,
      width: innerWidth, height: innerHeight, scale: devicePixelRatio,
      timezone: Intl.DateTimeFormat().resolvedOptions().timeZone,
      connection: navigator.connection ? {effectiveType: navigator.connection.effectiveType,
        rtt: navigator.connection.rtt} : null
    })""")


async def diagnose():
    """A blank, network-blocked context. Never opens account profiles or platform URLs."""
    from playwright.async_api import async_playwright
    result = dict(environment_version=ENVIRONMENT_VERSION, playwright=version("playwright"),
                  os=platform.system(), os_release=platform.release(), display=os.getenv("DISPLAY"),
                  image=os.getenv("MEDIACRAWLER_RELEASE"), checked_at=datetime.now(timezone.utc).isoformat())
    fonts = Path("/app/browser-fonts.txt")
    result["font_packages"] = fonts.read_text().splitlines() if fonts.exists() else []
    try:
        async with async_playwright() as pw:
            browser = await pw.chromium.launch(headless=False, args=["--window-size=1280,800"], timeout=15000)
            try:
                context = await browser.new_context(**CONTEXT_OPTIONS)
                await context.route("**/*", lambda route: route.abort())
                page = await context.new_page()
                result["browser"] = browser.version
                result["actual"] = await browser_metadata(page)
                result["capabilities"] = await page.evaluate("""() => ({
                  canvas: !!document.createElement('canvas').getContext('2d'),
                  webgl: !!document.createElement('canvas').getContext('webgl'),
                  webRTC: typeof RTCPeerConnection === 'function',
                  fontsReady: document.fonts.status === 'loaded',
                  plugins: navigator.plugins.length,
                  webdriver: navigator.webdriver
                })""")
                actual = result["actual"]
                result["checks"] = dict(browser_start=True,
                    viewport=actual["width"] == VIEWPORT["width"] and actual["height"] == VIEWPORT["height"],
                    screen=actual["screenWidth"] == VIEWPORT["width"] and actual["screenHeight"] == VIEWPORT["height"],
                    scale=actual["scale"] == 1, language=actual["language"] == "zh-CN",
                    timezone=actual["timezone"] == "Asia/Shanghai", version=result["playwright"] == PLAYWRIGHT_VERSION,
                    chromium=browser.version == CHROMIUM_VERSION)
            finally:
                await browser.close()
    except Exception as exc:
        result["error"] = type(exc).__name__
        result["checks"] = {"browser_start": False}
    return result
