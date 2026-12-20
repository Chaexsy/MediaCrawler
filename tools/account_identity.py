"""Read the signed-in user's label from the existing account menu, without navigation."""
from playwright.async_api import Error as PlaywrightError

from database import task_mapping as managed


ACCOUNT_LABELS = {
    "xhs": '.user-side-bar .user-name, .user-menu .nickname',
    "dy": '[data-e2e="user-info"] [data-e2e="user-name"], [data-e2e="user-avatar"] [data-e2e="user-name"], [data-e2e="user-menu"] .nickname',
    "wb": '.m-top-nav .user-name, .m-nav .screen-name',
    "tieba": '.u_username, #userbar .user-name, #userbar .u_username_title',
}


async def confirm_login(platform, client, page):
    if not managed.active():
        return False
    name = getattr(client, "login_nickname", None)
    if not isinstance(name, str) or not name.strip():
        try:
            name = await page.evaluate("selector => document.querySelector(selector)?.textContent?.trim()",
                                       ACCOUNT_LABELS[platform])
        except PlaywrightError:
            name = None
    return await managed.login_state(True, nickname=name)
