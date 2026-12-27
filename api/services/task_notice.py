"""Persist a task alert with its failure, then send it outside the queue lock."""

import asyncio
import json
import logging
import os
from datetime import timezone

from sqlalchemy import func, select

from database import task_models as m
from .task_errors import PUBLIC_RESPONSE_ERRORS, failure_context, safe_label
from .task_store import utcnow
from .verification_notice import BEIJING, send_dingtalk


# These messages are suitable for a group chat. The original exception or platform
# payload, account identifiers and signed links must never be forwarded here.
ALERTS = {
    "douyin_pc": ("抖音本地 PC 通道异常", "请在工作台核对本地 PC、Mihomo 和浏览器状态，恢复后手动继续。"),
    "business_response": ("平台业务响应异常", "在工作台核对该页响应，确认后点「重试」。"),
    "login_expired": ("登录失效", "请在工作台重新扫码登录，并核对账号风险记录。"),
    "login_timeout": ("扫码登录超时", "请在工作台重新扫码并在手机上确认。"),
    "login_unavailable": ("未能获取登录二维码", "请在账号中心重新登录。"),
    "rate_limited": ("平台限频", "等待限制结束后，在账号中心复核再继续。"),
    "restricted": ("账号受到限制", "请核对平台通知，在账号中心登记处理结果。"),
    "access_check": ("平台访问受限", "请核对平台通知和账号风险记录。"),
    "media_storage": ("MinIO 图片上传或校验失败", "请检查存储服务，恢复后点「继续」。"),
    "media_fetch": ("图片下载重试失败", "请检查网络，恢复后点「继续」。"),
    "media_disk": ("媒体中转盘告警", "请检查媒体数据盘的挂载和可用空间，恢复后点「继续」。"),
    "archive": ("原始响应归档失败", "请检查存储后点「重试」。"),
    "transport": ("网络或平台服务请求失败", "请检查网络和平台状态后点「重试」。"),
    "pagination_stalled": ("分页未推进或内容重复", "请核对分页结果后继续。"),
    "progress_timeout": ("分片长时间没有进展", "请检查任务日志及 Worker 状态后继续。"),
    "profile_busy": ("账号浏览器目录被占用", "请检查账号会话后重试。"),
    "proxy": ("代理连接或租约异常", "请检查代理状态后重试。"),
    "target_unavailable": ("无法读取采集目标", "请在工作台检查目标链接。"),
    "worker": ("采集任务异常中断", "请检查任务日志和 Worker 状态后重试。"),
}


def enqueue(db, task, shard, code, *, operation=None, detail=None, http_status=None, until=None):
    if task.purpose != "crawl" or code not in ALERTS:
        return
    title, action = ALERTS[code]
    reason = title
    if code == "business_response" and detail in PUBLIC_RESPONSE_ERRORS:
        reason = detail
    elif code == "media_disk" and detail:
        reason = detail
    if isinstance(http_status, int) and 400 <= http_status <= 599:
        reason += f"（HTTP {http_status}）"
    if until:
        local = until.replace(tzinfo=timezone.utc).astimezone(BEIJING)
        reason += f"，限制至 {local:%Y-%m-%d %H:%M:%S}（北京时间）"
    context = failure_context(task, shard, reason, operation)
    now = utcnow().replace(tzinfo=timezone.utc).astimezone(BEIJING)
    text = (f"### Glimmer · {title}\n\n任务：{safe_label(task.name)}\n\n{context}\n\n"
            f"第 {task.run_number} 轮 · 已发起 {task.requests_used} 次请求 · 累计收录 {task.content_count} 条\n\n"
            f"{now:%m-%d %H:%M:%S}（北京时间）\n\n{action}")
    payload = dict(code=code, title=f"Glimmer · {title}", text=text)
    db.add(m.CrawlerEvent(task_id=task.task_id, shard_id=shard.shard_id, event_type="task_notice_pending",
                          payload_json=json.dumps(payload, ensure_ascii=False)))


async def dispatch_pending(repo, after_id=0):
    """Return the last inspected id. Both workers can poll, but only one can claim an alert."""
    event = m.CrawlerEvent
    async with repo.sessions() as db:
        latest = await db.scalar(select(func.max(event.id))) or 0
    if latest <= after_id:
        return latest

    # All producers and consumers use the queue lock. A lower, still uncommitted
    # event cannot be skipped when advancing past another transaction's id.
    async with repo.write() as db:
        row = await db.scalar(select(event).where(
            event.id > after_id, event.id <= latest, event.event_type == "task_notice_pending"
        ).order_by(event.id).limit(1))
        if not row:
            return latest
        row.event_type = "task_notice_sending"
        event_id = row.id
        payload = json.loads(row.payload_json)

    delivered = False
    try:
        async with asyncio.timeout(7):
            await send_dingtalk(os.getenv("MEDIACRAWLER_DINGTALK_FAMILY_WEBHOOK", ""),
                                os.getenv("MEDIACRAWLER_DINGTALK_FAMILY_SECRET", ""),
                                payload["text"], title=payload["title"])
        delivered = True
    except Exception:
        # A lost response does not prove non-delivery. Never replay a claimed send.
        pass
    async with repo.write() as db:
        row = await db.get(event, event_id)
        if row:
            message = ("钉钉「家人」群任务异常通知已发送" if delivered else
                       "钉钉「家人」群任务异常通知未确认送达，请检查机器人配置和网络")
            row.event_type = "task_notice"
            row.payload_json = json.dumps(dict(code=payload["code"], delivered=delivered,
                                               message=message), ensure_ascii=False)
            db.add(m.CrawlerTaskLog(task_id=row.task_id, shard_id=row.shard_id,
                                    level="info" if delivered else "warning", message=message))
    return event_id


async def deliver_notices(repo):
    after_id = 0
    while True:
        try:
            after_id = await dispatch_pending(repo, after_id)
        except Exception:
            logging.getLogger(__name__).warning("任务异常通知队列暂时不可用")
        await asyncio.sleep(5)
