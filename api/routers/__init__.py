from .crawler import router as crawler_router
from .data import router as data_router
from .websocket import router as websocket_router
from .tasks import router as tasks_router, capabilities_router, accounts_router, proxy_router

__all__ = ["crawler_router", "data_router", "websocket_router", "tasks_router", "capabilities_router", "accounts_router", "proxy_router"]
