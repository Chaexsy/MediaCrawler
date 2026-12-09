import asyncio
from api.services.task_service import get_task_service

if __name__ == '__main__':
    asyncio.run(get_task_service().scheduler())
