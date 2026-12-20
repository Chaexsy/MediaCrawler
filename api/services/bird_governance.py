"""Incremental, in-place enrichment of the existing result tables."""
import asyncio
import json
import logging
import time
from collections import Counter
from datetime import datetime, timezone

import httpx
import sqlalchemy as sa

from api.services import bird_model
from api.services.task_results import RESULT_TABLES
from database import bird_classification as birds, models

LOG = logging.getLogger(__name__)
TABLES = {(platform, kind): pair[i] for platform, pair in RESULT_TABLES.items()
          for i, kind in enumerate(("content", "comments"))}
TABLES["bili", "dynamics"] = models.BilibiliUpDynamic
REVIEWED = ("人工复核", "AI校阅", "豆包校阅")
AI_QUEUE = ("待校阅", "重试1", "重试2")
TECHNICAL_FAILURE = "技术失败"
INPUTS = ("id", "last_modify_ts", "title", "desc", "content", "content_text", "text", "text_sha256", "lead_status",
          "withdrawn", "time", "create_time", "publish_time", "pub_ts", "bird_input_hash", "bird_method",
          "bird_category", "bird_details", "bird_updated_at", "bird_review", "bird_revision", "bird_tags",
          "bird_reward", "bird_ai_status")


def soft_model_error(error):
    return isinstance(error, dict) and error.get("code") == "evidence_mismatch"


def _detail_with_timestamp(detail):
    """Add an audit timestamp without retaining credentials or a raw response."""
    detail = dict(detail or {})
    detail.setdefault("processed_at", datetime.now(timezone.utc).isoformat())
    return detail


def technical_failure_values(row, platform, kind, detail):
    """Build the common projection for a row that automation could not finish."""
    detail = _detail_with_timestamp(detail)
    category = row.get("bird_category") or birds.UNKNOWN
    reward = row.get("bird_reward") if category == birds.LOST else None
    values = birds.annotate(
        row, platform, kind == "comments", None,
        (category, TECHNICAL_FAILURE, detail.get("message") or "自动治理失败"), reward,
    )
    values.update(
        bird_review=True,
        bird_method=TECHNICAL_FAILURE,
        bird_ai_status="失败",
        bird_details=json.dumps(detail, ensure_ascii=False),
    )
    return values


def inputs(table):
    return [getattr(table, key) for key in INPUTS if hasattr(table, key)]


def pending(table):
    return sa.or_(table.bird_revision.is_(None), table.bird_revision < birds.REVISION,
                  table.bird_checked_ts.is_(None), table.bird_checked_ts != sa.func.coalesce(table.last_modify_ts, 0))


async def training_examples(db, table):
    query = sa.select(*inputs(table)).where(
        table.bird_method.in_(REVIEWED), table.bird_category != birds.UNKNOWN,
        sa.or_(table.bird_method != "豆包校阅", table.bird_review.is_(False)),
        table.bird_checked_ts == sa.func.coalesce(table.last_modify_ts, 0),
    ).order_by(table.bird_updated_at.desc(), table.id.desc()).limit(2000)
    return [(birds.source_text(r), r["bird_category"], r.get("text_sha256"))
            for r in (await db.execute(query)).mappings() if "原文已更新" not in (r["bird_tags"] or "")]


def classify_page(rows, platform, kind, samples):
    model = birds.ExampleClassifier((text, category) for text, category, _ in samples)
    exact = {digest: category for _, category, digest in reversed(samples) if digest}
    page = []
    for row in rows:
        text = birds.source_text(row)
        same = row["bird_input_hash"] == birds.fingerprint(text)
        reviewed = row["bird_method"] in REVIEWED
        # Version 2 adds rewards. Keep the existing event decision when backfilling v1.
        reuse = same and (reviewed or row["bird_revision"] in (1, birds.REVISION))
        override = None
        if reuse or row["bird_method"] == "人工复核":
            reason = json.loads(row["bird_details"])["判断依据"]
            override = (row["bird_category"], row["bird_method"], reason)
        elif row.get("text_sha256") in exact:
            override = (exact[row["text_sha256"]], "同文复用", "与已校阅记录的标题和正文一致")
        reward = row["bird_reward"] if row["bird_method"] == "人工复核" else None
        result = birds.annotate(row, platform, kind == "comments", model, override, reward)
        if reuse:
            result["bird_review"] |= bool(row["bird_review"])
        if row["bird_method"] == "人工复核" and (not same or "原文已更新" in (row["bird_tags"] or "")):
            result["bird_review"] = True
            result["bird_tags"] = "、".join(filter(None, [result["bird_tags"], "原文已更新"]))
        result["bird_ai_status"] = row["bird_ai_status"] if reuse else None
        if not result["bird_ai_status"] and bird_model.needs_model(row, result):
            result["bird_ai_status"] = AI_QUEUE[0]
        page.append((row, result))
    return page


async def write_result(db, table, row, result):
    result["bird_updated_at"] = max(int(time.time() * 1000), (row["bird_updated_at"] or 0) + 1)
    change = sa.update(table).where(table.id == row["id"], table.last_modify_ts == row["last_modify_ts"],
                                    table.bird_updated_at == row["bird_updated_at"],
                                    table.bird_ai_status == row["bird_ai_status"]).values(**result)
    written = await db.execute(change)
    return written.rowcount == 1


async def govern(repo, batch=150):
    counts = Counter()
    for (platform, kind), table in TABLES.items():
        query = sa.select(*inputs(table)).where(pending(table)).order_by(table.id).limit(batch)
        async with repo.sessions() as db:
            rows = (await db.execute(query)).mappings().all()
            if not rows:
                continue
            samples = await training_examples(db, table)
            if table is not models.XhsNote and len(samples) < 100:
                shared = await training_examples(db, models.XhsNote)
                samples.extend((text, category, None) for text, category, _ in shared)
        page = await asyncio.to_thread(classify_page, rows, platform, kind, samples)
        # No queue lock or raw post writes. An intervening edit wins and is retried next pass.
        async with repo.sessions.begin() as db:
            for row, result in page:
                if await write_result(db, table, row, result):
                    counts[result["bird_category"]] += 1
    return counts


async def review_ambiguous(repo, limit=6):
    jobs = []
    async with repo.sessions() as db:
        for (platform, kind), table in TABLES.items():
            query = sa.select(*inputs(table)).where(
                ~pending(table), table.bird_ai_status.in_(AI_QUEUE), table.bird_method != "人工复核",
            ).order_by(table.bird_updated_at, table.id).limit(limit - len(jobs))
            jobs.extend((table, platform, kind, row) for row in (await db.execute(query)).mappings())
            if len(jobs) == limit:
                break
    if not jobs:
        return 0, []
    completed, errors = 0, []
    async with httpx.AsyncClient(timeout=15, trust_env=False) as client:
        for offset in range(0, len(jobs), 3):
            group = jobs[offset:offset + 3]
            answers = await asyncio.gather(*(bird_model.classify(client, row, kind, platform)
                                            for _, platform, kind, row in group))
            async with repo.sessions.begin() as db:
                for (table, platform, kind, row), (answer, error) in zip(group, answers):
                    if error:
                        detail = error if isinstance(error, dict) else bird_model.error_detail(
                            row, kind, "model_error", str(error), source_excerpt=bird_model.safe_excerpt(bird_model.excerpt(row)),
                        )
                        errors.append(detail)
                        attempt = AI_QUEUE.index(row["bird_ai_status"])
                        if detail.get("code") == "evidence_mismatch" or attempt + 1 >= len(AI_QUEUE):
                            values = technical_failure_values(row, platform, kind, detail)
                        else:
                            values = {"bird_ai_status": AI_QUEUE[attempt + 1]}
                    else:
                        category, quote, certain = answer
                        reason = f"{bird_model.configuration()} · {quote or '证据不足'}"
                        values = birds.annotate(row, platform, kind == "comments", None,
                                                (category, "豆包校阅", reason))
                        # A valid model response is an automatic result even when the
                        # model marks it uncertain.  Only a technical failure enters
                        # the operator queue.
                        values["bird_review"] = False
                        values["bird_ai_status"] = "已校阅"
                    if await write_result(db, table, row, values) and not error:
                        completed += 1
            if any(not soft_model_error(item) for item in errors):
                # Continue the bounded page so one failed record does not prevent
                # other records from receiving their retry or queue state.
                continue
    return completed, errors


async def run_periodically(repo):
    from . import governance_monitor as monitor

    while True:
        try:
            if await monitor.begin(repo):
                counts = await govern(repo)
                completed, errors = 0, []
                # Let the classifier record configuration failures through the same
                # retry budget as timeout and network failures.  This keeps the
                # final technical-failure queue complete and auditable.
                completed, errors = await review_ambiguous(repo)
                if not bird_model.configuration() and monitor.model_required() and not errors:
                    errors.append("模型配置缺失")
                await monitor.finish(repo, counts, completed, errors)
                if counts or completed or errors:
                    hard_errors = sum(not soft_model_error(item) for item in errors)
                    LOG.info("鸟类事件增量治理 %s，模型校阅 %d，异常 %d，待人工复核 %d",
                             dict(counts), completed, hard_errors, len(errors) - hard_errors)
        except Exception as exc:
            LOG.warning("鸟类事件治理稍后重试 (%s)", type(exc).__name__)
            try:
                await monitor.finish(repo, Counter(), 0, [f"治理执行失败（{type(exc).__name__}）"])
            except Exception:
                LOG.warning("治理状态写入失败")
        await asyncio.sleep(30)


async def review(repo, platform, kind, result_id, request):
    table = TABLES[platform, kind]
    async with repo.write() as db:
        row = (await db.execute(sa.select(*inputs(table)).where(table.id == result_id))).mappings().one_or_none()
        if not row:
            raise KeyError(result_id)
        if row["bird_updated_at"] != request.updated_at or row["last_modify_ts"] != request.source_ts:
            raise ValueError("原文或分类已更新，请重新打开详情")
        reward = request.reward or (row["bird_reward"] if request.category == row["bird_category"] else None)
        values = birds.annotate(row, platform, kind == "comments", None,
                                (request.category, "人工复核", request.reason.strip()), reward)
        values["bird_ai_status"] = None
        if not await write_result(db, table, row, values):
            raise ValueError("原文或分类已更新，请重新打开详情")
        return {k: v for k, v in values.items() if k not in ("bird_input_hash", "bird_checked_ts")}


def _source_url(row):
    for key in ("source_url", "note_url", "aweme_url", "video_url", "dynamic_url", "url"):
        value = row.get(key)
        if value:
            return str(value).split(",", 1)[0].strip()
    return ""


def _published_value(row):
    for key in ("publish_time", "pub_ts", "create_time", "time", "add_ts"):
        value = row.get(key)
        if value:
            return value.isoformat() if hasattr(value, "isoformat") else value
    return None


def _queue_item(row, platform, kind):
    try:
        detail = json.loads(row.get("bird_details") or "{}")
    except (TypeError, ValueError):
        detail = {"code": "invalid_details", "message": "技术失败详情格式异常"}
    source = birds.source_text(row)
    images = row.get("image_list") or row.get("pictures") or ""
    if isinstance(images, str):
        try:
            images = json.loads(images)
        except (TypeError, ValueError):
            images = [part.strip() for part in images.split(",") if part.strip()]
    if not isinstance(images, list):
        images = []
    return {
        "platform": platform,
        "kind": kind,
        "record_id": row["id"],
        "id": row["id"],
        "title": row.get("title") or "",
        "source_text": source,
        "original_text": source,
        "source_url": _source_url(row),
        "category": row.get("bird_category") or birds.UNKNOWN,
        "bird_category": row.get("bird_category") or birds.UNKNOWN,
        "reward": row.get("bird_reward"),
        "bird_reward": row.get("bird_reward"),
        "error_detail": detail,
        "error_code": detail.get("code", "unknown"),
        "model_response_summary": detail.get("response_excerpt", ""),
        "source_excerpt": detail.get("source_excerpt", birds.source_text(row)[:220]),
        "published_at": _published_value(row),
        "governance_time": row.get("bird_updated_at"),
        "updated_at": row.get("bird_updated_at"),
        "source_ts": row.get("last_modify_ts"),
        "source_version": row.get("content_version") or row.get("bird_revision"),
        "bird_revision": row.get("bird_revision"),
        "images": images[:12],
        "video_url": row.get("video_url") or row.get("video_download_url") or "",
        "cover_url": row.get("cover_url") or "",
    }


async def review_queue(repo, platform=None, kind=None, error_code=None, limit=20, offset=0):
    jobs = []
    total = 0
    async with repo.sessions() as db:
        for (item_platform, item_kind), table in TABLES.items():
            if platform and item_platform != platform:
                continue
            if kind and item_kind != kind:
                continue
            query = sa.select(*inputs(table)).where(
                table.bird_method == TECHNICAL_FAILURE,
                table.bird_review.is_(True),
            ).order_by(table.bird_updated_at, table.id)
            rows = (await db.execute(query)).mappings().all()
            for row in rows:
                item = _queue_item(row, item_platform, item_kind)
                if error_code and item["error_code"] != error_code:
                    continue
                jobs.append(item)
    jobs.sort(key=lambda item: (item["governance_time"] or 0, item["record_id"]))
    total = len(jobs)
    return {"items": jobs[offset:offset + limit], "total": total, "limit": limit, "offset": offset}


async def review_technical(repo, decision, operator):
    platform, kind, result_id = decision["platform"], decision["kind"], decision["record_id"]
    table = TABLES[platform, kind]
    async with repo.write() as db:
        row = (await db.execute(sa.select(*inputs(table)).where(table.id == result_id))).mappings().one_or_none()
        if not row:
            raise KeyError(result_id)
        if row["bird_method"] != TECHNICAL_FAILURE or not row["bird_review"]:
            raise ValueError("该记录已处理或不在技术失败队列中")
        if row["bird_updated_at"] != decision.get("updated_at") or row["last_modify_ts"] != decision.get("source_ts"):
            raise ValueError("原文或治理结果已更新，请重新加载")
        category = decision["category"]
        reward = decision.get("reward") if category == birds.LOST else None
        if category == birds.LOST and reward not in ("有偿", "无偿", "未说明"):
            raise ValueError("丢失寻鸟必须选择酬谢类型")
        try:
            details = json.loads(row["bird_details"] or "{}")
        except (TypeError, ValueError):
            details = {}
        details["manual_review"] = {
            "source": "运营后台人工复核",
            "operator": operator,
            "time": datetime.now(timezone.utc).isoformat(),
            "old": {"category": row.get("bird_category"), "reward": row.get("bird_reward"),
                    "method": row.get("bird_method"), "review": bool(row.get("bird_review"))},
            "new": {"category": category, "reward": reward, "method": "人工复核", "review": False},
            "result": "success",
        }
        values = birds.annotate(row, platform, kind == "comments", None,
                                (category, "人工复核", "运营后台人工复核"), reward)
        values.update(
            bird_method="人工复核", bird_review=False, bird_ai_status=None,
            bird_details=json.dumps(details, ensure_ascii=False),
        )
        if not await write_result(db, table, row, values):
            raise ValueError("原文或治理结果已更新，请重新加载")
        return _queue_item({**row, **values}, platform, kind)


async def review_batch(repo, items, operator):
    results = []
    for decision in items:
        try:
            item = await review_technical(repo, decision, operator)
            results.append({"status": "success", "platform": decision["platform"], "kind": decision["kind"],
                            "record_id": decision["record_id"], "item": item})
        except KeyError:
            results.append({"status": "failed", "platform": decision.get("platform"), "kind": decision.get("kind"),
                            "record_id": decision.get("record_id"), "message": "记录不存在"})
        except ValueError as exc:
            message = str(exc)
            results.append({"status": "conflict" if "更新" in message or "已处理" in message else "failed",
                            "platform": decision.get("platform"), "kind": decision.get("kind"),
                            "record_id": decision.get("record_id"), "message": message})
    return {"results": results, "success": sum(item["status"] == "success" for item in results),
            "conflict": sum(item["status"] == "conflict" for item in results),
            "failed": sum(item["status"] == "failed" for item in results)}
