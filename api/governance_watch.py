"""Watch governance even when the scheduler or its database is offline."""
import asyncio
import logging
import os
import time
from pathlib import Path

from api.services import governance_monitor as monitor
from api.services.task_store import get_task_repository


async def main():
    repo = get_task_repository()
    last_check = time.monotonic()
    next_alert = 0
    next_disk_check = 0
    while True:
        try:
            async with asyncio.timeout(16):
                await monitor.check_alert(repo)
            if next_alert:
                async with monitor.locked(repo) as (_, state, _):
                    monitor.log(state, "治理监测已恢复数据库连接")
            last_check = time.monotonic()
            next_alert = 0
        except Exception:
            now = time.monotonic()
            logging.warning("数据治理监测无法读取服务状态")
            if now - last_check > monitor.STALE.total_seconds() and now >= next_alert:
                sent = await monitor.notify("连续 120 秒无法读取治理状态，请检查采集数据库连接")
                next_alert = float("inf") if sent else now + 300
        if os.getenv('CRAWLER_MEDIA_STAGING_DIR') and time.monotonic() >= next_disk_check:
            next_disk_check = time.monotonic() + 30
            try:
                async with asyncio.timeout(12):
                    await monitor.check_storage(repo)
            except Exception as exc:
                logging.warning('磁盘容量检查异常 %s', type(exc).__name__)
        Path("/tmp/mediacrawler-heartbeat").touch()
        await asyncio.sleep(10)


if __name__ == "__main__":
    asyncio.run(main())
