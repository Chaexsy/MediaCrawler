"""Account aliases are unique within a platform and independent of task titles."""
from config.capabilities import PLATFORMS


def account_name(platform, names, requested=None):
    taken = {name.strip().casefold() for name in names}
    if requested is not None:
        name = requested.strip()
        if not name:
            raise ValueError("请输入账号名称")
        if name.casefold() in taken:
            raise ValueError("该平台已有同名账号，请换一个账号名称")
        return name

    prefix = PLATFORMS.get(platform, platform) + "账号"
    number = 1
    while f"{prefix} {number:02d}".casefold() in taken:
        number += 1
    return f"{prefix} {number:02d}"


def display_name(nickname, remark, names):
    taken = {name.casefold() for name in names}
    suffix = f"（{remark}）" if remark else ""
    base = nickname[:255 - len(suffix)] + suffix
    result = base
    number = 2
    while result.casefold() in taken:
        index = f" · {number:02d}"
        result = base[:255 - len(index)] + index
        number += 1
    return result


async def refresh_name(db, account):
    from sqlalchemy import select
    from database.task_models import CrawlerAccount

    if account.nickname:
        names = await db.scalars(select(CrawlerAccount.name).where(
            CrawlerAccount.platform == account.platform, CrawlerAccount.account_id != account.account_id))
        account.name = display_name(account.nickname, account.remark, names)
