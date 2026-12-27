"""Durable scheduler state and incident notifications, shared with the watchdog."""
import asyncio
import json
import os
import time
from contextlib import asynccontextmanager
from datetime import timedelta

import sqlalchemy as sa

from database.task_models import RuntimeHeartbeat
from . import bird_model, media_store, model_usage
from .bird_governance import AI_QUEUE, TABLES, needs_technical_review, pending
from .task_store import iso, utcnow
from .verification_notice import send_dingtalk

INSTANCE = "bird-governance"
STALE = timedelta(seconds=120)
CONSOLE = "https://birdie.chenenlabs.com/api/ops/network-leads/governance"


def model_required():
    return os.getenv("BIRD_MODEL_REQUIRED") == "true"


def log(state, message, level="正常", detail=None):
    entry = {"time": iso(utcnow()), "level": level, "message": message[:120]}
    if detail:
        entry["detail"] = detail
    state["logs"] = [entry, *state.get("logs", [])[:79]]


@asynccontextmanager
async def locked(repo):
    async with repo.write() as db:
        beat = await db.get(RuntimeHeartbeat, INSTANCE)
        if not beat:
            beat = RuntimeHeartbeat(instance=INSTANCE, role="governance", seen_at=utcnow(), accepting_tasks=True)
            db.add(beat)
        state = json.loads(beat.environment_json or "{}")
        yield beat, state, db
        beat.environment_json = json.dumps(state, ensure_ascii=False)


async def begin(repo):
    async with locked(repo) as (beat, state, db):
        await model_usage.ensure_meter(db)
        now = utcnow()
        if beat.started_at and now - beat.started_at < STALE:
            return False
        beat.seen_at = now
        state["model"] = bird_model.configuration()
        if not beat.accepting_tasks:
            beat.started_at = None
            return False
        beat.started_at = now
        return True


async def finish(repo, counts, completed, errors):
    async with locked(repo) as (beat, state, _):
        now = utcnow()
        beat.seen_at = now
        beat.started_at = None
        state["last_run"] = iso(now)
        state["runs"] = state.get("runs", 0) + 1
        if counts or completed:
            state["last_change"] = iso(now)
            categories = "、".join(f"{name} {count}" for name, count in counts.items())
            log(state, f"本地治理 {counts.total()} 条，模型校阅 {completed} 条　{categories}")
        soft_errors = [item for item in errors if isinstance(item, dict) and item.get("code") == "evidence_mismatch"]
        for detail in soft_errors:
            row_id = detail.get("row_id") or "未知"
            log(state, f"单条模型结果已转人工复核 · 记录 {row_id}", "告警", detail)
        hard_errors = [item for item in errors if item not in soft_errors]
        if hard_errors:
            detail = hard_errors[0] if isinstance(hard_errors[0], dict) else {"message": str(hard_errors[0]), "code": "unknown"}
            state["error"] = detail.get("message", "治理执行异常")
            state["error_detail"] = detail
            log(state, f"{state['error']} · 本轮 {len(hard_errors)} 次异常", "异常", detail)
        else:
            state["last_success"] = iso(now)
            if state.pop("error", None):
                state.pop("error_detail", None)
                log(state, "治理轮次恢复正常")
            if not counts and not completed and time.time() - state.get("idle_at", 0) > 900:
                log(state, "增量检查完成，本轮无更新")
                state["idle_at"] = time.time()


def incident(beat, state):
    if utcnow() - beat.seen_at > STALE:
        return "数据治理心跳超过 120 秒未更新"
    return state.get("error")


async def check_alert(repo):
    async with locked(repo) as (beat, state, _):
        problem = incident(beat, state)
        if not problem:
            state.pop("alert", None)
            return
        alert = state.get("alert", {})
        if alert.get("problem") == problem and (alert.get("sent") or time.time() - alert["at"] < 300):
            return
        claim = {"problem": problem, "at": time.time()}
        state["alert"] = claim
        detail = state.get("error_detail")
        log(state, f"{problem}，正在发送钉钉通知", "告警", detail)
    sent = await notify(problem, detail)
    async with locked(repo) as (_, state, _):
        if state.get("alert") == claim:
            state["alert"]["sent"] = sent
        log(state, "钉钉已确认接收" if sent else "钉钉未确认送达，持续异常将在 5 分钟后重试", "通知" if sent else "异常")


def detail_text(detail):
    if not isinstance(detail, dict):
        return ""
    labels = {
        "code": "错误代码", "row_id": "记录编号", "platform": "平台", "kind": "记录类型",
        "model": "模型", "http_status": "HTTP 状态", "finish_reason": "完成原因",
        "category": "模型分类", "evidence": "模型证据", "certain": "模型确定性",
        "evidence_in_raw": "原文直接匹配", "evidence_in_normalized": "规范化匹配",
        "response_keys": "返回字段", "response_excerpt": "返回摘要", "source_excerpt": "原文摘要",
        "elapsed_ms": "耗时毫秒", "timeout_seconds": "超时秒数", "processed_at": "处理时间",
    }
    rows = []
    for key, label in labels.items():
        value = detail.get(key)
        if value is not None:
            if isinstance(value, list):
                value = ", ".join(map(str, value))
            rows.append(f"{label}：{value}")
    return "\n".join(rows)


async def check_storage(repo):
    storage = media_store.disk_status()
    storage['checked_at'] = iso(utcnow())
    warnings = storage['warnings']
    async with locked(repo) as (_, state, _):
        state['storage'] = storage
        last = state.get('disk_alert', {})
        if not warnings:
            if state.pop('disk_alert', None):
                log(state, '磁盘容量已恢复正常')
            return
        # Free space fluctuates between samples. Notify on level changes only.
        codes = sorted(warnings)
        if last.get('codes') == codes and (last.get('sent') or time.time() - last['at'] < 300):
            return
        claim = {'codes': codes, 'at': time.time()}
        state['disk_alert'] = claim
        message = '。'.join(warnings.values())
        log(state, message, '告警')
    sent = await notify(message, title='鸟宝回家 · 磁盘容量告警')
    async with locked(repo) as (_, state, _):
        if state.get('disk_alert') == claim:
            state['disk_alert']['sent'] = sent
            log(state, '磁盘告警已送达钉钉' if sent else '磁盘告警未确认送达，5 分钟后重试',
                '通知' if sent else '异常')


async def notify(problem, detail=None, *, title="鸟宝回家 · 数据治理异常"):
    diagnostic = detail_text(detail)
    text = f"### {title}\n\n{problem}\n\n{diagnostic}\n\n[查看治理日志]({CONSOLE})"
    try:
        async with asyncio.timeout(8):
            await send_dingtalk(os.getenv("MEDIACRAWLER_DINGTALK_FAMILY_WEBHOOK", ""),
                                os.getenv("MEDIACRAWLER_DINGTALK_FAMILY_SECRET", ""),
                                text, title=title)
        return True
    except Exception:
        return False


async def control(repo, action, operator):
    async with locked(repo) as (beat, state, db):
        if action == "retry":
            count = 0
            for table in TABLES.values():
                result = await db.execute(sa.update(table).where(table.bird_ai_status == "失败").values(
                    bird_ai_status=AI_QUEUE[0]))
                count += result.rowcount
            message = f"重新提交 {count} 条模型失败记录"
        else:
            beat.accepting_tasks = action == "resume"
            message = "恢复自动治理" if beat.accepting_tasks else "暂停自动治理，当前轮结束后生效"
        log(state, f"{operator} · {message}", "管理")


async def snapshot(repo):
    def metrics(table):
        def count(condition):
            return sa.func.count(sa.case((condition, 1)))
        return sa.select(sa.func.count(), count(pending(table)), count(table.bird_review.is_(True)),
                         count(table.bird_ai_status.in_(AI_QUEUE)), count(table.bird_ai_status == "失败"),
                         count(table.bird_ai_status == "已校阅"), count(table.bird_category == "丢失寻鸟"),
                         count(table.bird_reward == "有偿"), count(table.bird_reward == "无偿"),
                         count(table.bird_reward == "未说明"),
                         count(needs_technical_review(table))).select_from(table)

    async with repo.sessions() as db:
        beat = await db.get(RuntimeHeartbeat, INSTANCE)
        usage = await model_usage.snapshot(db)
        rows = (await db.execute(sa.union_all(*(metrics(t) for t in TABLES.values())))).all()
    names = ["total", "pending", "review", "queued", "failed", "completed", "lost", "paid", "unpaid", "unspecified", "technical"]
    totals = dict(zip(names, map(sum, zip(*rows))))
    if not beat:
        return {"status": "等待启动", "enabled": True, "counts": totals, "logs": [], "usage": usage}
    state = json.loads(beat.environment_json or "{}")
    error = incident(beat, state)
    status = "治理中" if beat.started_at else "运行正常"
    if not beat.accepting_tasks:
        status = "暂停中" if beat.started_at else "已暂停"
    if error or totals["failed"]:
        status = "运行异常" if error else "有校阅失败"
    return {"status": status, "enabled": beat.accepting_tasks, "heartbeat": iso(beat.seen_at),
            "error": error, "error_detail": state.get("error_detail"), "counts": totals,
            "model": state.get("model"), "runs": state.get("runs", 0),
            "last_success": state.get("last_success"), "last_change": state.get("last_change"),
            "logs": state.get("logs", []), "usage": usage, "storage": state.get("storage")}
