"""Incremental, in-place enrichment of the existing result tables."""
import asyncio
import json
import logging
import time
from collections import Counter
from datetime import datetime, timezone

import httpx
import sqlalchemy as sa

from api.services import bird_model, model_usage
from api.services.task_results import RESULT_TABLES
from database import bird_classification as birds, lead_state, models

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
          "bird_reward", "bird_ai_status", "image_object_keys", "video_preview_key", "media_status",
          "sighting_address", "location")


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
    detail = {**_details(values), **detail}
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
        previous = _details(row)
        if reuse or row["bird_method"] == "人工复核":
            reason = previous.get("判断依据") or previous.get("message") or "沿用原分类"
            override = (row["bird_category"], row["bird_method"], reason)
        elif row.get("text_sha256") in exact:
            override = (exact[row["text_sha256"]], "同文复用", "与已校阅记录的标题和正文一致")
        reward = row["bird_reward"] if row["bird_method"] == "人工复核" else None
        closed = row.get('lead_status') == 'resolved' or '已解决' in (row.get('bird_tags') or '').split('、')
        result = birds.annotate(row, platform, kind == "comments", model, override, reward,
                                resolved=True if closed else None)
        resolved = '已解决' in result['bird_tags'].split('、')
        if reuse and not resolved:
            result["bird_review"] |= bool(row["bird_review"])
        if reuse or row['bird_method'] == '人工复核':
            result['bird_details'] = json.dumps({**previous, **_details(result)}, ensure_ascii=False)
        if row["bird_method"] == "人工复核" and (not same or "原文已更新" in (row["bird_tags"] or "")):
            result["bird_review"] = True
            result["bird_tags"] = "、".join(filter(None, [result["bird_tags"], "原文已更新"]))
        result["bird_ai_status"] = row["bird_ai_status"] if reuse and not resolved else None
        if not result["bird_ai_status"] and bird_model.needs_model(row, result):
            result["bird_ai_status"] = AI_QUEUE[0]
        page.append((row, result))
    return page


async def write_result(db, table, row, result):
    if hasattr(table, "lead_status") and row.get("lead_status") in lead_state.OPEN_STATES:
        if "已解决" in (result.get("bird_tags") or "").split('、'):
            result["lead_status"] = "resolved"
        elif result.get("bird_category") == birds.OTHER and result.get("bird_method") == "人工复核":
            result["lead_status"] = "dismissed"
    result["bird_updated_at"] = max(int(time.time() * 1000), (row["bird_updated_at"] or 0) + 1)
    change = sa.update(table).where(table.id == row["id"], table.last_modify_ts == row["last_modify_ts"],
                                    table.bird_updated_at == row["bird_updated_at"],
                                    table.bird_ai_status == row["bird_ai_status"])
    if hasattr(table, 'lead_status'):
        change = change.where(table.lead_status == row.get('lead_status'))
    change = change.values(**result)
    written = await db.execute(change)
    if written.rowcount and result.get('bird_method') == '人工复核':
        from database import content_intake, task_mapping
        for platform in ('xhs', 'dy', 'wb'):
            model, _, field = task_mapping.TABLES[platform]
            if table is model:
                identity = await db.scalar(sa.select(getattr(table, field)).where(table.id == row['id']))
                await content_intake.invalidate(db, platform, identity)
    return written.rowcount == 1


def _details(row):
    try:
        value = json.loads(row.get("bird_details") or "{}")
        return value if isinstance(value, dict) else {}
    except (TypeError, ValueError):
        return {}


def _clear_irrelevant(row):
    from database import content_intake
    if row.get("bird_method") == "人工复核" or row.get("bird_category") != birds.OTHER:
        return None
    decision = content_intake.local_decision(row)
    detail = _details(row)
    reason = detail.get("判断依据") or detail.get("message") or ""
    strong = bool(decision and decision.excluded) or (
        row.get('lead_status') == 'dismissed' and row.get('bird_ai_status') == '已校阅'
    ) or reason in {
        "游戏、商品或其他主题", "非鸟类物品或宠物", "其他宠物、推广或观鸟", "非鸟类捡拾事件",
        "观鸟记录", "日常内容", "日常、非宠物鸟或无关主题", "未提及鸟类事件",
    }
    if not strong:
        return None
    detail.update({"auto_governance": "明确无关，保留原始数据和媒体，排除小程序展示",
                   "exclusion_reason": reason or (decision.reason if decision else '已确认无关')})
    return {"bird_review": False, "bird_ai_status": '已校阅' if row.get('bird_ai_status') == '已校阅' else None,
            "bird_details": json.dumps(detail, ensure_ascii=False)}


def _resolved_result(row, platform):
    if row.get('bird_method') == '人工复核' or '已解决' in (row.get('bird_tags') or '').split('、'):
        return None
    text = birds.source_text(row)
    if not birds.resolution_evidence(text):
        return None
    category = birds.resolved_category(text, row.get('bird_category'))
    if not category:
        return None
    detail = _details(row)
    method = row['bird_method'] if row.get('bird_method') in REVIEWED else '规则'
    result = birds.annotate(row, platform, False, None,
                            (category, method, detail.get('判断依据') or '原帖明确更新了事件结果'),
                            row.get('bird_reward'), resolved=True)
    result['bird_ai_status'] = '已校阅' if row.get('bird_ai_status') == '已校阅' else None
    return result


def _legacy_tag_result(row):
    tags = [tag for tag in (row.get("bird_tags") or "").split("、") if tag and tag != "疑似已解决"]
    if len(tags) == len([tag for tag in (row.get("bird_tags") or "").split("、") if tag]):
        return None
    detail = _details(row)
    detail["auto_governance"] = "移除旧的疑似已解决标签，改用事件状态字段"
    return {"bird_tags": "、".join(tags), "bird_details": json.dumps(detail, ensure_ascii=False)}


def reconcile_result(row, platform, kind):
    """Recheck original evidence locally. Never replay a historical model call."""
    if row.get('withdrawn') or row.get('bird_method') == '人工复核':
        return None
    text = birds.source_text(row)
    if kind != 'comments':
        resolved = _resolved_result(row, platform)
        if resolved:
            return resolved
        if (row.get('bird_category') in (birds.ADOPT, birds.UNKNOWN) and
                birds.commercial_post(birds.TOPIC.sub(' ', text))):
            result = birds.annotate(row, platform, False, None, (birds.OTHER, '规则', '明确交易广告'))
            result.update(bird_review=False, bird_ai_status=None)
            return result
    if row.get('bird_review'):
        detail = _details(row)
        quote = detail.get('evidence') or ''
        if (row.get('bird_method') == TECHNICAL_FAILURE and detail.get('code') == 'evidence_mismatch'
                and detail.get('category') == birds.OTHER and detail.get('certain') is True
                and detail.get('finish_reason') == 'stop' and detail.get('evidence_in_normalized') is True
                and 40 < len(quote) < 120 and '[已隐藏]' not in quote
                and bird_model.evidence_in_text(quote, bird_model.excerpt(row))
                and not conflicts_with_event(row, birds.OTHER)):
            result = birds.annotate(row, platform, kind == 'comments', None,
                                    (birds.OTHER, '豆包校阅', f"{detail.get('model')} · {quote[:40]}"))
            result.update(bird_review=False, bird_ai_status='已校阅')
            return result
        irrelevant = _clear_irrelevant(row)
        if irrelevant and not conflicts_with_event(row, birds.OTHER):
            return irrelevant
        if (row.get('bird_ai_status') == '待人工复核' and detail.get('code') == 'intake_review'
                and row.get('bird_category') in (birds.OTHER, birds.UNKNOWN)):
            return {'bird_ai_status': AI_QUEUE[0]}
    return _legacy_tag_result(row)


async def reconcile_existing(repo, batch=500):
    """On startup, walk already classified data once, in bounded transactions."""
    changed = Counter()
    for (platform, kind), table in TABLES.items():
        after = 0
        while True:
            async with repo.sessions.begin() as db:
                rows = (await db.execute(sa.select(*inputs(table)).where(
                    table.id > after, ~pending(table), table.bird_method != '人工复核'
                ).order_by(table.id).limit(batch))).mappings().all()
                if not rows:
                    break
                after = rows[-1]['id']
                for row in rows:
                    result = reconcile_result(row, platform, kind)
                    if result and await write_result(db, table, row, result):
                        changed['已解决' if '已解决' in (result.get('bird_tags') or '').split('、') else '历史校正'] += 1
    return changed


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


def conflicts_with_event(row, category):
    text = birds.TOPIC.sub(' ', birds.source_text(row))
    if category == birds.OTHER:
        return bool((birds.BIRD.search(text) or birds.species_names(text)) and
                    (birds.PICKUP.search(text) or birds.OWNER.search(text) or birds.FINDER.search(text)))
    return category in birds.EVENTS and row.get('bird_category') in birds.EVENTS and row['bird_category'] != category


async def review_ambiguous(repo, limit=6):
    jobs = []
    async with repo.sessions() as db:
        for (platform, kind), table in TABLES.items():
            query = sa.select(*inputs(table)).where(
                ~pending(table), table.bird_ai_status.in_(AI_QUEUE), table.bird_method != "人工复核",
            ).order_by(table.bird_updated_at, table.id).limit(limit - len(jobs))
            if hasattr(table, 'media_status'):
                query = query.where(sa.or_(table.media_status.is_(None), table.media_status != 'pending',
                                           table.bird_updated_at < int(time.time() * 1000) - 300000))
            jobs.extend((table, platform, kind, row) for row in (await db.execute(query)).mappings())
            if len(jobs) == limit:
                break
    if not jobs:
        return 0, []
    completed, errors = 0, []
    async with httpx.AsyncClient(timeout=15, trust_env=False) as client:
        for offset in range(0, len(jobs), 3):
            group = jobs[offset:offset + 3]
            usages = []
            answers = []
            for (_, platform, kind, row) in group:
                usage = {}
                usages.append(usage)
                intake = _details(row)
                if intake.get('code') == 'intake_review' and intake.get('message') in (
                        '证据不足或需要结合图片', '模型与线索提示冲突'):
                    answer, error = (birds.UNKNOWN, '', False), None
                else:
                    answer, error = await bird_model.classify(client, row, kind, platform, usage=usage)
                conflict = bool(answer and conflicts_with_event(row, answer[0]))
                needs_vision = soft_model_error(error) or bool(answer and (
                    answer[0] == birds.UNKNOWN or not answer[2] or conflict))
                used_images = False
                if needs_vision:
                    images = await bird_model.representative_images(row, platform)
                    if images:
                        vision_usage = {}
                        usages.append(vision_usage)
                        used_images = True
                        answer, error = await bird_model.classify(
                            client, row, kind, platform, usage=vision_usage, images=images
                        )
                        conflict = bool(answer and conflicts_with_event(row, answer[0]))
                answers.append((answer, error, conflict, used_images))
            async with repo.write() as db:
                await model_usage.record(db, usages)
            async with repo.sessions.begin() as db:
                for (table, platform, kind, row), (answer, error, conflict, used_images) in zip(group, answers):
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
                        uncertain = conflict or not certain or category == birds.UNKNOWN
                        label = category if not uncertain else birds.UNKNOWN
                        values = birds.annotate(row, platform, kind == 'comments', None, (label, '豆包校阅', reason))
                        values.update(bird_review=False, bird_ai_status='已校阅')
                        if uncertain and '已解决' not in values['bird_tags'].split('、'):
                            message = '判断与原帖事件线索冲突' if conflict else '证据不足，无法确认事件类别'
                            message += '，已结合图片复核' if used_images else '，没有可用的归档图片'
                            detail = bird_model.error_detail(row, kind, 'conflict' if conflict else 'insufficient',
                                message, category=category, certain=certain, evidence=quote, vision=used_images)
                            values.update(bird_review=True, bird_ai_status='待人工复核',
                                          bird_details=json.dumps({**_details(values), **detail}, ensure_ascii=False))
                    if await write_result(db, table, row, values) and not error:
                        completed += 1
    return completed, errors


async def run_periodically(repo):
    from . import governance_monitor as monitor

    reconciled_once = False
    while True:
        try:
            if await monitor.begin(repo):
                reconciled = Counter() if reconciled_once else await reconcile_existing(repo)
                reconciled_once = True
                counts = await govern(repo)
                # Let the classifier record configuration failures through the same
                # retry budget as timeout and network failures.  This keeps the
                # final technical-failure queue complete and auditable.
                completed, errors = await review_ambiguous(repo)
                if not bird_model.configuration() and monitor.model_required() and not errors:
                    errors.append("模型配置缺失")
                await monitor.finish(repo, counts, completed, errors)
                counts.update(reconciled)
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
        if not isinstance(detail, dict):
            raise ValueError("invalid review details")
    except (TypeError, ValueError):
        detail = {"code": "invalid_details", "message": "技术失败详情格式异常"}
    source = birds.source_text(row)
    body = row.get('desc') or row.get('content') or row.get('content_text') or row.get('text') or ''
    place = detail.get('地点原文') or row.get('sighting_address')
    if not place:
        place = birds.event_details(birds.TOPIC.sub(' ', source), None, birds.SEEN).get('地点原文')
    region = [detail.get('事件省份'), detail.get('事件城市')]
    location = ''.join(dict.fromkeys(part for part in region if part and part not in (place or '')))
    images = row.get("image_list") or row.get("pictures") or ""
    if isinstance(images, str):
        try:
            images = json.loads(images)
        except (TypeError, ValueError):
            images = [part.strip() for part in images.split(",") if part.strip()]
    if not isinstance(images, list):
        images = []
    object_keys = row.get("image_object_keys") or []
    if isinstance(object_keys, str):
        try:
            object_keys = json.loads(object_keys)
        except (TypeError, ValueError):
            object_keys = []
    if not isinstance(object_keys, list):
        object_keys = []
    return {
        "platform": platform,
        "kind": kind,
        "record_id": row["id"],
        "id": row["id"],
        "title": row.get("title") or "",
        "original_body": body,
        "resolved": row.get('lead_status') == 'resolved' or '已解决' in (row.get('bird_tags') or '').split('、'),
        "source_text": source,
        "original_text": source,
        "source_url": _source_url(row),
        "category": row.get("bird_category") or birds.UNKNOWN,
        "bird_category": row.get("bird_category") or birds.UNKNOWN,
        "bird_method": row.get("bird_method") or "",
        "bird_review": bool(row.get("bird_review")),
        "bird_ai_status": row.get("bird_ai_status") or "",
        "reward": row.get("bird_reward"),
        "bird_reward": row.get("bird_reward"),
        "error_detail": detail,
        "error_code": str(detail.get("code") or "unknown"),
        "model_response_summary": detail.get("response_excerpt", ""),
        "source_excerpt": detail.get("source_excerpt", birds.source_text(row)[:220]),
        "published_at": _published_value(row),
        "governance_time": row.get("bird_updated_at"),
        "updated_at": row.get("bird_updated_at"),
        "source_ts": row.get("last_modify_ts"),
        "source_version": row.get("content_version") or row.get("bird_revision"),
        "bird_revision": row.get("bird_revision"),
        "event_location": location + (place or ''),
        "review_reason": detail.get("message") or detail.get("判断依据") or detail.get("code") or "待人工确认",
        "images": images[:12],
        "minio_image_count": min(len(object_keys), 100),
        "has_minio_cover": bool(row.get("video_preview_key")),
        "video_url": (row.get("video_url") or row.get("video_download_url") or "").split(',', 1)[0].strip(),
        "cover_url": row.get("cover_url") or "",
    }


def needs_technical_review(table):
    return sa.and_(table.bird_review.is_(True), sa.or_(
        table.bird_method == TECHNICAL_FAILURE, table.bird_ai_status == '待人工复核'))


async def review_queue(repo, platform=None, kind=None, error_code=None, limit=20, offset=0):
    jobs = []
    codes = set()
    media = ("source_url", "note_url", "aweme_url", "video_url", "dynamic_url", "url",
             "image_list", "pictures", "cover_url", "video_download_url", "content_version",
             "image_object_keys", "video_preview_key", "media_status", "sighting_address", "location")
    async with repo.sessions() as db:
        for (item_platform, item_kind), table in TABLES.items():
            if platform and item_platform != platform:
                continue
            if kind and item_kind != kind:
                continue
            fields = [getattr(table, key) for key in media if hasattr(table, key) and key not in INPUTS]
            query = sa.select(*inputs(table), *fields).where(needs_technical_review(table))
            rows = (await db.execute(query)).mappings().all()
            for row in rows:
                item = _queue_item(row, item_platform, item_kind)
                codes.add(item["error_code"])
                if error_code and item["error_code"] != error_code:
                    continue
                jobs.append(item)
    jobs.sort(key=lambda item: (item["governance_time"] or 0, item["record_id"], item["platform"], item["kind"]))
    return {"items": jobs[offset:offset + limit], "total": len(jobs), "limit": limit, "offset": offset,
            "error_codes": sorted(codes)}


async def review_technical(repo, decision, operator):
    platform, kind, result_id = decision["platform"], decision["kind"], decision["record_id"]
    table = TABLES[platform, kind]
    async with repo.write() as db:
        row = (await db.execute(sa.select(*inputs(table)).where(table.id == result_id))).mappings().one_or_none()
        if not row:
            raise KeyError(result_id)
        if not row['bird_review'] or (row['bird_method'] != TECHNICAL_FAILURE and row['bird_ai_status'] != '待人工复核'):
            raise ValueError("该记录已处理或已退出人工复核队列")
        if row["bird_updated_at"] != decision.get("updated_at") or row["last_modify_ts"] != decision.get("source_ts"):
            raise ValueError("原文或治理结果已更新，请重新加载")
        category = decision["category"]
        resolved = decision.get('resolved', False)
        if resolved and (category not in birds.EVENTS or kind == 'comments'):
            raise ValueError('只能为丢失寻鸟、捡拾收留或现场目击的原帖标记已解决')
        reward = decision.get("reward") if category == birds.LOST else None
        if category == birds.LOST and reward not in ("有偿", "无偿", "未说明"):
            raise ValueError("丢失寻鸟必须选择酬谢类型")
        values = birds.annotate(row, platform, kind == 'comments', None,
                                (category, '人工复核', '运营后台人工复核'), reward, resolved=resolved)
        details = {**_details(row), **_details(values)}
        details["manual_review"] = {
            "source": "运营后台人工复核",
            "operator": operator,
            "time": datetime.now(timezone.utc).isoformat(),
            "old": {"category": row.get("bird_category"), "reward": row.get("bird_reward"),
                    "method": row.get("bird_method"), "review": bool(row.get("bird_review"))},
            "new": {"category": category, "reward": reward, "method": "人工复核", "review": False,
                    "resolved": resolved},
            "result": "success",
        }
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
