# -*- coding: utf-8 -*-
# Copyright (c) 2025 relakkes@gmail.com
#
# This file is part of MediaCrawler project.
# Repository: https://github.com/NanmiCoder/MediaCrawler/blob/main/api/routers/crawler.py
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

from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse
from ..schemas import CrawlerStartRequest, CrawlerStatusResponse
from ..services.legacy import legacy as crawler_manager

router = APIRouter(prefix="/crawler", tags=["crawler"])


@router.post("/start")
async def start_crawler(request: CrawlerStartRequest):
    try:
        await crawler_manager.start(request)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from None
    return {"status": "ok", "message": "Crawler started successfully"}


@router.post("/stop")
async def stop_crawler():
    await crawler_manager.stop()
    return {"status": "ok", "message": "Crawler stopped successfully"}


@router.get("/status", response_model=CrawlerStatusResponse)
async def get_crawler_status():
    return await crawler_manager.status()


@router.get("/logs")
async def get_logs(limit: int = 100):
    return {"logs": await crawler_manager.logs(limit)}


@router.get("/qrcode/status")
async def get_qrcode_status():
    path = await crawler_manager.qr()
    try:
        return (
            {"ready": True, "updated_at": path.stat().st_mtime_ns // 1000000}
            if path
            else {"ready": False, "updated_at": None}
        )
    except FileNotFoundError:
        return {"ready": False, "updated_at": None}


@router.get("/qrcode")
async def get_qrcode():
    path = await crawler_manager.qr()
    if not path:
        raise HTTPException(404, "Login QR code is not ready")
    return FileResponse(path, media_type="image/png", headers={"Cache-Control": "no-store"})
