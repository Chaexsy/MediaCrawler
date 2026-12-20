"""Public failure context shared by the shard process, supervisor and workbench."""
import asyncio
import json
import re
from contextvars import ContextVar
from datetime import datetime, timezone

from sqlalchemy import select

from config.capabilities import PLATFORMS


current_operation = ContextVar("current_operation", default=None)
GENERIC_RESPONSE_ERROR = "平台返回异常业务结果，未提交当前分页断点，请核对原始响应"
XHS_SEARCH_PATH = "/api/sns/web/v1/search/notes"
INTERFACES = {
    "login": "登录检查", "navigation": "页面导航", "search": "搜索接口", "detail": "详情接口",
    "creator": "作者主页接口", "comments": "评论接口", "sub_comments": "评论回复接口",
    "metadata": "地点补查接口", "media": "图片下载", "verification": "人工验证",
    "storage": "MinIO 图片存储", "disk": "媒体磁盘空间检查",
}

# Some DataFetchError messages come directly from the platform, including entire response bodies.
# Only fixed application messages can cross the child process boundary.
PUBLIC_RESPONSE_ERRORS = frozenset({
    "小红书搜索响应缺少有效的笔记列表", "小红书搜索响应缺少结果列表", "小红书详情与候选笔记不匹配",
    "小红书详情缺少结果列表", "小红书响应缺少业务状态", "小红书返回异常业务码", "小红书未返回有效业务响应",
    "小红书作者链接或页面数据无效", "笔记详情缺少必要字段", "原请求未返回目标笔记",
    "原请求缺少业务数据", "原请求未返回评论列表", "原请求未返回作者笔记列表", "评论响应缺少列表",
    "回复响应为空", "回复响应缺少列表", "作者响应缺少笔记列表", "登录检查响应无法解析",
    "登录检查缺少业务状态", "账号登录状态尚未确认", "登录检查未返回有效响应",
    "抖音搜索返回异常业务码或缺少结果列表", "抖音返回未知业务错误", "详情未返回目标作品",
    "作者信息与目标不匹配", "抖音响应缺少当前操作的结果列表", "作者响应缺少作品列表",
    "评论为空但平台仍标记有下一页", "回复为空但平台仍标记有下一页", "搜索结果为空但仍标记有下一页",
    "结果为空但平台仍标记有下一页", "平台响应无法解析", "短链接未返回有效目标", "作品详情缺少必要字段",
    "抖音目标链接无效", "抖音作者链接无效", "微博搜索响应缺少结果列表", "微博搜索结果缺少有效帖子 ID",
    "微博长文缺少正文", "微博详情缺少必要字段", "微博未返回作者信息", "微博响应缺少业务状态",
    "原请求未返回目标作者", "原请求未返回微博列表", "微博详情未返回有效内容", "微博详情响应无法解析",
    "微博详情与目标不匹配", "作者响应缺少微博列表",
})

PUBLIC_TRANSPORT_ERRORS = frozenset({
    f"{label}{detail}"
    for label in ("小红书", "抖音", "微博")
    for detail in (
        "页面连接被远端重置，请检查网络出口或平台可用性",
        "页面连接超时，请检查网络出口或平台可用性",
        "页面域名解析失败，请检查 DNS 配置",
        "代理连接失败，请检查代理配置",
        "页面导航失败，请检查网络出口或平台可用性",
        "浏览器启动失败，请检查 Playwright 浏览器安装",
    )
})


def is_public_diagnostic(value):
    return value in PUBLIC_RESPONSE_ERRORS or value in PUBLIC_TRANSPORT_ERRORS


def safe_label(value):
    # Task names and search targets are operator input. Never put a share URL or credentials in chat.
    if re.search(r"(?i)://|www\.|[?&=]|\b(?:cookie|authorization|bearer|token|secret)\b|[a-zA-Z0-9_-]{32,}", value):
        return "已隐藏"
    return re.sub(r"[\r\n<>`*_\[\]()!#@\\]", " ", value).strip()[:80]


def empty_xhs_search_end(payload):
    if not isinstance(payload, dict) or payload.get("success") is not True or str(payload.get("code")) != "0":
        return False
    data = payload.get("data")
    return isinstance(data, dict) and data.get("has_more") is False and "items" not in data


async def explain_previous_search_failure(db, item):
    """Annotate old generic failures on read, only if the final archived response confirms the cause."""
    if (item["last_error"] != GENERIC_RESPONSE_ERROR or item["status"] != "failed" or not item["finished_at"]
            or item["platform"] != "xhs" or item["crawler_type"] != "search" or item["risk_blocked"]):
        return
    from database.raw_archive import RawResponse, read_archive

    shard = next((s for s in item["shards"] if s["status"] == "failed" and s["last_error"] == GENERIC_RESPONSE_ERROR), None)
    if not shard:
        return
    row = await db.scalar(select(RawResponse).where(
        RawResponse.task_id == item["task_id"], RawResponse.run_number == item["run_number"],
        RawResponse.shard_id == shard["shard_id"], RawResponse.platform == "xhs",
    ).order_by(RawResponse.captured_at.desc()).limit(1))
    if not row or row.body_size > 4096 or row.status_code != 200 or not row.endpoint.endswith(XHS_SEARCH_PATH):
        return
    elapsed = datetime.fromisoformat(item["finished_at"]) - row.captured_at.replace(tzinfo=timezone.utc)
    if not 0 <= elapsed.total_seconds() <= 60:
        return
    try:
        _, body = await asyncio.to_thread(read_archive, row)
        if empty_xhs_search_end(json.loads(body)):
            item["last_error"] = shard["last_error"] = (
                f"小红书 · 搜索接口 {XHS_SEARCH_PATH} · 关键词「{safe_label(shard['target'])}」 · 第 {shard['current_page']} 页 · "
                "旧版将空末页误判为异常，点击「重试」可从此页继续。")
    except Exception:
        # An unavailable historical archive must not prevent the task from being retried.
        return


def failure_context(task, shard, message, operation=None):
    parts = [PLATFORMS.get(task.platform, task.platform)]
    if task.platform == "xhs" and operation == "search":
        parts.append(f"搜索接口 {XHS_SEARCH_PATH}")
    elif operation in INTERFACES:
        parts.append(INTERFACES[operation])
    if task.purpose == "crawl":
        if task.crawler_type == "search":
            parts.append(f"关键词「{safe_label(shard.target)}」")
        else:
            parts.append(f"分片 {shard.target_index + 1}")
        parts.append(f"第 {shard.current_page} 页")
    parts.append(message)
    return " · ".join(parts)
