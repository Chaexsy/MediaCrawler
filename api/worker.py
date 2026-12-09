# -*- coding: utf-8 -*-
"""Dedicated persistent worker entrypoint."""
import asyncio

from api.services.task_service import get_task_service


if __name__ == "__main__":
    asyncio.run(get_task_service().run_worker_loop())
