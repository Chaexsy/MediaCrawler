"""DingTalk notifications and short-lived links for one manual verification event."""

import asyncio
import base64
import hashlib
import hmac
import ipaddress
import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Literal
from urllib.parse import parse_qs, urlsplit

import httpx
from cryptography.fernet import InvalidToken
from pydantic import BaseModel
from sqlalchemy import select

from database import task_mapping as ctx, task_models as m
from .secrets import cipher
from .task_store import get_task_repository, report, utcnow

PLATFORMS = {"xhs": "小红书", "dy": "抖音", "wb": "微博"}
BEIJING = timezone(timedelta(hours=8))


class VerificationLink(BaseModel):
    purpose: Literal["manual-verification-v1"] = "manual-verification-v1"
    task_id: str
    shard_id: str
    account_id: str
    event_id: str
    session_id: str | None
    deadline: datetime

    def matches(self, row, state) -> bool:
        return (self.account_id == row.account_id and self.session_id == state.get("session_id")
                and self.event_id == state.get("event_id") and self.deadline > utcnow())

    def url(self, origin: str) -> str:
        parts = urlsplit(origin)
        if (not parts.hostname or parts.username is not None or parts.path not in ("", "/")
                or parts.query or parts.fragment or re.search(r"[\s\\()<>]", origin)):
            raise ValueError("验证入口需配置为工作台的源地址")
        if parts.scheme != "https":
            if parts.scheme != "http" or not (parts.hostname == "localhost" or ipaddress.ip_address(parts.hostname).is_private):
                raise ValueError("外部验证入口需要 HTTPS")
        # Fragments stay out of the request URL, access logs and link previews.
        token = cipher().encrypt(self.model_dump_json().encode()).decode()
        return f"{origin.rstrip('/')}/verify#{token}"

    @classmethod
    def read(cls, token: str):
        try:
            if not token or len(token) > 2048:
                raise ValueError()
            data = json.loads(cipher().decrypt(token.encode(), ttl=600))
            if data.get("purpose") != "manual-verification-v1":
                raise ValueError()
            link = cls.model_validate(data)
            if link.deadline <= utcnow():
                raise ValueError()
            return link
        except (InvalidToken, ValueError, TypeError, AttributeError):
            raise ValueError("验证链接已失效，请查看最新的任务状态") from None


async def send_dingtalk(webhook: str, secret: str, text: str, *, title: str = "采集任务需要人工验证"):
    url = urlsplit(webhook)
    tokens = parse_qs(url.query).get("access_token", [])
    if (url.scheme != "https" or url.netloc != "oapi.dingtalk.com" or url.path != "/robot/send"
            or len(tokens) != 1 or not secret):
        raise ValueError("请检查家人群加签机器人的配置")
    timestamp = str(int(time.time() * 1000))
    digest = hmac.new(secret.encode(), f"{timestamp}\n{secret}".encode(), hashlib.sha256).digest()
    params = {"access_token": tokens[0], "timestamp": timestamp, "sign": base64.b64encode(digest).decode()}
    body = {"msgtype": "markdown", "markdown": {"title": title, "text": text}}
    # Retry only connection failures. A lost response may have already delivered the alert.
    transport = httpx.AsyncHTTPTransport(retries=1, trust_env=False)
    async with httpx.AsyncClient(transport=transport, timeout=3, trust_env=False) as client:
        response = await client.post("https://oapi.dingtalk.com/robot/send", params=params, json=body)
        if response.status_code != 200 or str(response.json().get("errcode")) != "0":
            raise ValueError("钉钉未确认发送成功")


async def reserve_notice(event_id, session_id):
    """Deduplicate under the lease lock, then release it before contacting DingTalk."""
    async with ctx.ownership(recording_response=True) as (db, task, shard):
        if session_id:
            marker = await db.scalar(select(m.CrawlerCheckpoint).where(
                m.CrawlerCheckpoint.shard_id == shard.shard_id,
                m.CrawlerCheckpoint.scope == ctx.scope_key("verification", "")))
            state = json.loads(marker.payload_json) if marker else {}
            if (task.control_requested or state.get("event_id") != event_id
                    or state.get("session_id") != session_id or state.get("notice_session") == session_id
                    or state.get("phase") not in ("awaiting_human", "awaiting_access")):
                return None
            deadline = datetime.fromisoformat(state["deadline"])
            if deadline.tzinfo:
                deadline = deadline.astimezone(timezone.utc).replace(tzinfo=None)
            if deadline <= utcnow():
                return None
            state["notice_session"] = session_id
            marker.payload_json = json.dumps(state, ensure_ascii=False)
            prompt = ("请在手机上完成人工验证，再点「检查并继续」。" if state["phase"] == "awaiting_human"
                      else "接口受限，请核对平台提示后点「检查并继续」。")
        else:
            # Navigation and media can block a task without an interactive browser.
            risk = await db.get(m.CrawlerRiskEvent, event_id)
            if (not risk or risk.resolved_at or risk.shard_id != shard.shard_id
                    or risk.account_id != shard.account_id or risk.state != "verification"):
                return None
            evidence = json.loads(risk.evidence_json)
            if evidence.get("notice_requested"):
                return None
            risk.evidence_json = json.dumps({**evidence, "notice_requested": True})
            deadline = utcnow() + timedelta(minutes=10)
            prompt = "页面或媒体请求触发验证，任务已暂停。请在账号中心核对风险记录。"
        link = VerificationLink(task_id=task.task_id, shard_id=shard.shard_id, account_id=shard.account_id,
                                event_id=event_id, session_id=session_id, deadline=deadline)
        name = re.sub(r"[\r\n<>`*_\[\]()!#@\\]", " ", task.name)[:80]
        return link, name, PLATFORMS.get(task.platform, "采集"), prompt


async def notify_verification(event_id: str, session_id: str | None = None):
    webhook = os.getenv("MEDIACRAWLER_DINGTALK_FAMILY_WEBHOOK", "")
    if not webhook:
        return
    try:
        notice = await reserve_notice(event_id, session_id)
        if not notice:
            return
        link, name, platform, prompt = notice
        try:
            address = link.url(os.getenv("MEDIACRAWLER_VERIFICATION_ORIGIN", ""))
            action = "打开安全验证" if session_id else "查看验证状态"
            local_time = link.deadline.replace(tzinfo=timezone.utc).astimezone(BEIJING)
            text = (f"### {platform} · 需要人工验证\n\n任务：{name}\n\n{prompt}\n\n"
                    f"链接有效至 {local_time:%m-%d %H:%M:%S}（北京时间）\n\n[{action}]({address})")
            async with asyncio.timeout(7):
                await send_dingtalk(webhook, os.getenv("MEDIACRAWLER_DINGTALK_FAMILY_SECRET", ""), text)
            delivered = True
        except Exception:
            # Transport exceptions may contain the signed webhook URL.
            delivered = False
        async with get_task_repository().sessions.begin() as db:
            current = await db.get(m.CrawlerTask, link.task_id)
            if current:
                report(db, current, "钉钉「家人」群验证通知已发送" if delivered else "钉钉「家人」群验证通知发送失败，请检查机器人和验证入口配置",
                       "verification_notice", "info" if delivered else "warning", link.shard_id,
                       {"event_id": event_id, "delivered": delivered})
    except (ctx.BoundaryExit, Exception):
        # Notification storage failures must never terminate a manual browser session.
        return
