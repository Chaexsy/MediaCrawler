"""Import an earlier, stopped Chromium profile into the account inventory once."""

import asyncio
import os
import shutil
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5
from database import task_models as m
from api.services.task_store import get_task_repository


async def main():
    root = Path(os.environ["MEDIACRAWLER_ACCOUNT_PROFILE_ROOT"])
    old = root.parent / "xhs_user_data_dir"
    if not old.is_dir():
        return
    repo = get_task_repository()
    aid = str(uuid5(NAMESPACE_URL, "mediacrawler:legacy:xhs"))
    destination = root / "xhs" / aid
    async with repo.sessions() as db:
        if await db.get(m.CrawlerAccount, aid):
            return
    destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if not destination.exists():
        from tempfile import TemporaryDirectory

        with TemporaryDirectory(dir=destination.parent) as staging:
            profile = Path(staging) / "profile"
            shutil.copytree(
                old,
                profile,
                symlinks=True,
                ignore=shutil.ignore_patterns(
                    "Singleton*", "DevToolsActivePort", "Cache", "Code Cache", "GPUCache"
                ),
            )
            profile.rename(destination)
    async with repo.write() as db:
        db.add(
            m.CrawlerAccount(
                account_id=aid,
                platform="xhs",
                name=await repo.account_alias(db, "xhs"),
                legacy_default=True,
                login_type="qrcode",
                profile_path=str(destination),
            )
        )
    await repo.close()
    print("Existing XHS profile imported for verification")


if __name__ == "__main__":
    asyncio.run(main())
