# -*- coding: utf-8 -*-
# Copyright (c) 2025 relakkes@gmail.com
#
# This file is part of MediaCrawler project.
# Repository: https://github.com/NanmiCoder/MediaCrawler/blob/main/api/routers/websocket.py
# GitHub: https://github.com/NanmiCoder
# Licensed under NON-COMMERCIAL LEARNING LICENSE 1.1
#
# 声明：本代码仅供学习和研究目的使用。使用者应遵守以下原则：
# 1. 不得用于任何商业用途。
# 2. 使用时应遵守目标平台的使用条款和robots.txt规则。
# 3. 不得进行大规模爬取或对平台造成运营干扰。
# 4. 应合理控制请求频率，避免给目标平台带来不必要的负担。
# 5. 不得用于任何非法或不当的用途。
#
# 详细许可条款请参阅项目根目录下的LICENSE文件。
# 使用本代码即表示您同意遵守上述原则和LICENSE中的所有条款。

import asyncio
from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from ..services.legacy import legacy

router = APIRouter(tags=["websocket"])


@router.websocket("/ws/logs")
async def websocket_logs(websocket: WebSocket):
    await websocket.accept()
    cursor = None
    try:
        while True:
            for entry in await legacy.logs(500, cursor):
                await websocket.send_json(entry)
                cursor = entry["id"]
            try:
                if await asyncio.wait_for(websocket.receive_text(), 1) == "ping":
                    await websocket.send_text("pong")
            except asyncio.TimeoutError:
                pass
    except WebSocketDisconnect:
        pass


@router.websocket("/ws/status")
async def websocket_status(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            await websocket.send_json(await legacy.status())
            await asyncio.sleep(1)
    except WebSocketDisconnect:
        pass


tasks_ws = APIRouter(tags=["task-streams"])


@tasks_ws.websocket("/ws/tasks/{task_id}")
async def websocket_task(websocket: WebSocket, task_id: str):
    """Stream a task snapshot and newly persisted logs."""
    from ..services.task_service import get_task_service

    service = get_task_service()
    await websocket.accept()
    last_log_id = None
    try:
        while True:
            task = await service.repo.get_task(task_id)
            if task is None:
                await websocket.send_json({"type": "error", "detail": "Task not found"})
                return
            logs = await service.repo.logs(task_id, limit=100, after_id=last_log_id)
            await websocket.send_json({"type": "snapshot", "task": task, "logs": logs})
            if logs:
                last_log_id = max(int(item["id"]) for item in logs)
            try:
                await asyncio.wait_for(websocket.receive_text(), timeout=2.0)
            except asyncio.TimeoutError:
                pass
    except WebSocketDisconnect:
        return
    except Exception:
        return


@tasks_ws.websocket("/ws/tasks")
async def websocket_tasks(websocket: WebSocket):
    """Stream the task board snapshots."""
    from ..services.task_service import get_task_service

    service = get_task_service()
    await websocket.accept()
    try:
        while True:
            tasks, total = await service.repo.list_tasks(limit=100)
            await websocket.send_json({"type": "snapshot", "items": tasks, "total": total})
            try:
                await asyncio.wait_for(websocket.receive_text(), timeout=3.0)
            except asyncio.TimeoutError:
                pass
    except WebSocketDisconnect:
        return
    except Exception:
        return
