"""Translate the original single-run HTTP API onto the same durable worker queue."""

import config
from api.services.task_store import get_task_repository
from api.services.task_service import find_qr
from config.capabilities import PLATFORMS


class LegacyCrawler:
    async def start(self, request):
        repo = get_task_repository()
        platform = request.platform.value
        mode = request.crawler_type.value
        target_fields = {
            "search": request.keywords,
            "detail": request.specified_ids,
            "creator": request.creator_ids,
        }
        target_text = target_fields[mode]
        if not target_text:
            defaults = {
                "xhs": ("XHS_SPECIFIED_NOTE_URL_LIST", "XHS_CREATOR_ID_LIST"),
                "dy": ("DY_SPECIFIED_ID_LIST", "DY_CREATOR_ID_LIST"),
                "wb": ("WEIBO_SPECIFIED_ID_LIST", "WEIBO_CREATOR_ID_LIST"),
                "tieba": ("TIEBA_SPECIFIED_ID_LIST", "TIEBA_CREATOR_URL_LIST"),
                "ks": ("KS_SPECIFIED_ID_LIST", "KS_CREATOR_ID_LIST"),
                "bili": ("BILI_SPECIFIED_ID_LIST", "BILI_CREATOR_ID_LIST"),
                "zhihu": ("ZHIHU_SPECIFIED_ID_LIST", "ZHIHU_CREATOR_URL_LIST"),
            }
            target_text = (
                config.KEYWORDS
                if mode == "search"
                else ",".join(getattr(config, defaults[platform][int(mode == "creator")]))
            )
        cfg = dict(
            name="旧版控制台 · " + platform,
            platform=platform,
            crawler_type=mode,
            login_type=request.login_type.value,
            targets=[t.strip() for t in target_text.replace("，", ",").split(",") if t.strip()],
            filters={},
            account_ids=[request.account_id] if request.account_id else [],
            content_limit=request.max_notes_count or config.CRAWLER_MAX_NOTES_COUNT,
            comment_limit=request.max_comments_count or config.CRAWLER_MAX_COMMENTS_COUNT_SINGLENOTES,
            recovery_policy="auto" if platform in PLATFORMS else "manual",
            request_interval=max(5, config.CRAWLER_MAX_SLEEP_SEC),
            **request.model_dump(
                mode="json",
                include={
                    "enable_comments",
                    "enable_sub_comments",
                    "enable_media",
                    "headless",
                    "start_page",
                    "request_budget",
                    "save_option",
                },
            ),
        )
        if not cfg["targets"]:
            raise ValueError("请提供采集目标")
        if request.account_id and request.cookies:
            raise ValueError("使用已登记账号时请在账号中心管理登录状态")
        await repo.create(cfg, legacy=True, cookie=request.cookies, queue=True)
        return True

    async def stop(self):
        repo = get_task_repository()
        task = await repo.latest_legacy()
        if task and task["status"] in ("queued", "running", "awaiting_login", "pausing", "stopping"):
            await repo.action(task["task_id"], "stop")
        return True

    async def status(self):
        task = await get_task_repository().latest_legacy() or {}
        raw = task.get("status")
        status = {
            "queued": "running",
            "running": "running",
            "awaiting_login": "running",
            "pausing": "stopping",
            "paused": "error",
            "stopping": "stopping",
            "failed": "error",
            "interrupted": "error",
        }.get(raw, "idle")
        reason = task.get("source_block") or task.get("last_error")
        if raw == "awaiting_login":
            reason = reason or "等待账号登录"
        if raw in ("paused", "pausing"):
            reason = reason or "任务已暂停，需在工作台手动继续"
        return dict(
            status=status,
            task_id=task.get("task_id"), error_code=task.get("error_code"),
            requests_used=task.get("requests_used", 0), request_budget=task.get("request_budget"),
            last_page_at=task.get("last_page_at"),
            task_status=raw,
            risk_blocked=task.get("risk_blocked", False),
            blocked_reason=reason if raw in ("paused", "pausing", "awaiting_login", "failed", "interrupted") or task.get("risk_blocked") else None,
            platform=task.get("platform"),
            crawler_type=task.get("crawler_type"),
            started_at=task.get("started_at"),
            error_message=reason if status == "error" else task.get("last_error"),
        )

    async def logs(self, limit=100, after_id=None):
        repo = get_task_repository()
        task = await repo.latest_legacy()
        entries = (
            await repo.logs(task["task_id"], limit if limit > 0 else 1000, after_id) if task else []
        )
        return [
            dict(id=r["id"], timestamp=r["created_at"][11:19], level=r["level"], message=r["message"])
            for r in entries
        ]

    async def qr(self):
        repo = get_task_repository()
        task = await repo.latest_legacy()
        return await find_qr(repo, task_id=task["task_id"]) if task else None


legacy = LegacyCrawler()
