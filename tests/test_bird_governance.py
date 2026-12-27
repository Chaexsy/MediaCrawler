import json
from collections import Counter
from datetime import datetime, timedelta
from unittest.mock import AsyncMock

import httpx
import pytest
from sqlalchemy import select

from api.main import app
from api.services import bird_model, governance_monitor as monitor, model_usage
from api.services.bird_governance import govern, reconcile_existing, review_ambiguous, review_queue
from database import bird_classification as birds, task_mapping
from database.models import XhsNote, XhsNoteComment
from tests.test_source_budgets import queue, start


@pytest.mark.asyncio
async def test_storage_alert_is_independent_and_deduplicated(queue, monkeypatch):
    from types import SimpleNamespace
    from api.services import media_store

    monkeypatch.setenv('CRAWLER_MEDIA_MIN_FREE_GIB', '6')
    monkeypatch.setenv('CRAWLER_SYSTEM_WARN_GIB', '8')
    monkeypatch.setenv('CRAWLER_MEDIA_WARN_GIB', '12')
    monkeypatch.setattr(monitor, 'send_dingtalk', AsyncMock())
    system, media = 4, 380
    monkeypatch.setattr(media_store, 'free_space_gib', lambda: media)
    monkeypatch.setattr(media_store, 'shutil', SimpleNamespace(disk_usage=lambda path: SimpleNamespace(free=system * 2**30)))
    await monitor.check_storage(queue)
    media_store.check_space()
    system = 5
    await monitor.check_storage(queue)
    assert monitor.send_dingtalk.await_count == 1
    assert '系统盘' in monitor.send_dingtalk.await_args.args[2]
    media = 10
    await monitor.check_storage(queue)
    assert monitor.send_dingtalk.await_count == 2
    assert media_store.has_space() and not media_store.has_space(5 * 2**30)
    media = 5
    await monitor.check_storage(queue)
    assert monitor.send_dingtalk.await_count == 3 and not media_store.has_space()
    system, media = 12, 380
    await monitor.check_storage(queue)
    snapshot = await monitor.snapshot(queue)
    assert snapshot['storage']['warnings'] == {}
    assert snapshot['logs'][0]['message'] == '磁盘容量已恢复正常'


@pytest.mark.parametrize("text, expected", [
    ("悬赏两千找我家的鸟", "有偿"), ("#有偿找鹦鹉[话题]#", "有偿"),
    ("找到必有重谢", "有偿"), ("找到给500元", "有偿"), ("给线索会发66元红包", "有偿"),
    ("鸟叫元宝，买来500元，谢谢转发", "未说明"), ("没有酬金", "无偿"),
    ("无偿寻鸟，感谢大家", "无偿"), ("无悬赏", "无偿"), ("有偿领养的鸟飞了", "未说明"),
])
def test_reward_commitment(text, expected):
    assert birds.reward_evidence(text)[0] == expected


@pytest.mark.asyncio
async def test_monitor_and_reward_backfill(queue, monkeypatch):
    monkeypatch.setenv("BIRD_GOVERNANCE_TOKEN", "test-control")
    monkeypatch.setattr(monitor, "send_dingtalk", AsyncMock())
    async with queue.write() as db:
        db.add(XhsNote(note_id="lost", title="重金寻鸟，找到必有重谢", bird_revision=1))
        db.add(XhsNote(note_id="found", title="捡到一只玄凤，已经带回家"))
    assert await monitor.begin(queue)
    assert not await monitor.begin(queue)
    await monitor.finish(queue, await govern(queue), 0, [])
    path = "/api/internal/governance"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get(path)).status_code == 403
        client.headers["Authorization"] = "Bearer test-control"
        data = (await client.get(path)).json()
        assert data["counts"]["paid"] == 1 and data["counts"]["total"] == 2
        assert data["logs"] and data["last_success"]
        await client.post(path, json={"action": "pause", "operator": "ops"})
        assert not await monitor.begin(queue)
        await client.post(path, json={"action": "resume", "operator": "ops"})
        assert await monitor.begin(queue)
        await monitor.finish(queue, Counter(), 0, ["模型请求超时"])
        await monitor.check_alert(queue)
        await monitor.check_alert(queue)
        assert monitor.send_dingtalk.await_count == 1
        await monitor.finish(queue, Counter(), 0, [])
        await monitor.check_alert(queue)
        async with monitor.locked(queue) as (beat, _, _):
            beat.seen_at -= timedelta(seconds=121)
        await monitor.check_alert(queue)
        assert monitor.send_dingtalk.await_count == 2
        resp = await client.get("/api/data/records", params={"bird_reward": "有偿"})
        row = resp.json()["items"][0]
        assert row["bird_reward"] == "有偿" and resp.json()["total"] == 1
        await client.post(f"/api/data/records/xhs/content/{row['id']}/category", json={
            "category": birds.LOST, "reward": "无偿", "reason": "原帖补充", "updated_at": row["bird_updated_at"],
            "source_ts": row["last_modify_ts"],
        })
        assert (await monitor.snapshot(queue))["counts"]["unpaid"] == 1


@pytest.mark.asyncio
async def test_evidence_mismatch_is_logged_without_service_failure(queue):
    assert await monitor.begin(queue)
    detail = {
        "code": "evidence_mismatch",
        "message": "模型判断缺少有效原文依据",
        "row_id": 42,
        "platform": "xhs",
        "evidence": "编造的引文",
    }
    await monitor.finish(queue, Counter(), 1, [detail])
    snapshot = await monitor.snapshot(queue)
    assert snapshot["status"] == "运行正常"
    assert snapshot["error"] is None
    warning = next(item for item in snapshot["logs"] if item["level"] == "告警")
    assert warning["detail"]["row_id"] == 42


@pytest.mark.asyncio
async def test_model_usage_beijing_midnight_and_missing_reports(queue, monkeypatch):
    before = datetime(2026, 12, 25, 15, 59, 59)
    after = before + timedelta(seconds=1)
    monkeypatch.setattr(model_usage, 'utcnow', lambda: after + timedelta(days=1))
    async with queue.write() as db:
        await model_usage.record(db, [dict(requested_at=before, prompt_tokens=13, completion_tokens=2),
                                      dict(requested_at=after, total_tokens=22), {}, dict(requested_at=after)])
    async with queue.write() as db:
        await model_usage.record(db, [dict(requested_at=before, prompt_tokens=3, completion_tokens=7)])
    report = (await monitor.snapshot(queue))['usage']
    first, second, third = report['by_day']
    assert first == dict(date='2026-12-25', calls=2, prompt_tokens=16, completion_tokens=9,
                         total_tokens=25, incomplete_calls=0)
    assert second['calls'] == second['incomplete_calls'] == 2 and second['total_tokens'] == 22
    assert third['date'] == '2026-12-27' and third['calls'] == third['total_tokens'] == 0
    monkeypatch.setattr(model_usage, 'utcnow', lambda: after + timedelta(days=89))
    rows = (await monitor.snapshot(queue))['usage']['by_day']
    assert len(rows) == 90 and rows[0] == second


@pytest.mark.asyncio
async def test_governance_counts_usage_even_when_evidence_fails(queue, monkeypatch):
    async with queue.write() as db:
        db.add(XhsNote(note_id='ambiguous', title='小鸟', note_url='https://example.org/bird'))
    await govern(queue)
    monkeypatch.setattr(bird_model, 'configuration', lambda: 'fixture')
    monkeypatch.setenv('BIRD_MODEL_KEY', 'fixture')
    response = httpx.Response(200, json={
        'usage': {'prompt_tokens': 10, 'completion_tokens': 4, 'total_tokens': 14},
        'choices': [{'finish_reason': 'stop', 'message': {'content': json.dumps({
            'category': birds.FOUND, 'evidence': '虚构', 'certain': True})}}],
    })
    monkeypatch.setattr(httpx.AsyncClient, 'post', AsyncMock(return_value=response))
    assert (await review_ambiguous(queue))[0] == 0
    report = await monitor.snapshot(queue)
    assert report['counts']['technical'] == 1
    day = report['usage']['by_day'][-1]
    assert (day['calls'], day['total_tokens'], day['incomplete_calls']) == (1, 14, 0)
    async with queue.write() as db:
        db.add(XhsNote(note_id='legacy', title='早期记录', bird_method='规则', bird_review=True,
                       bird_ai_status='待人工复核', bird_details='{}'))
    items = await review_queue(queue, error_code='evidence_mismatch')
    assert items['total'] == 1 and items['items'][0]['source_url'] == 'https://example.org/bird'
    assert items['error_codes'] == ['evidence_mismatch', 'unknown']
    assert (await monitor.snapshot(queue))['counts']['technical'] == (await review_queue(queue))['total'] == 2


@pytest.mark.asyncio
async def test_ambiguous_model_failures_and_retry(queue, monkeypatch):
    async with queue.write() as db:
        db.add(XhsNote(note_id="unclear", title="小鸟"))
        db.add(XhsNote(note_id="empty", title=""))
    await govern(queue)
    monkeypatch.setattr(bird_model, "classify", AsyncMock(return_value=(None, "模型请求超时")))
    monkeypatch.setattr(bird_model, 'representative_images', AsyncMock(return_value=[]))
    for _ in range(3):
        completed, errors = await review_ambiguous(queue)
        assert completed == 0 and errors[0]["message"] == "模型请求超时"
    assert await review_ambiguous(queue) == (0, [])
    assert (await monitor.snapshot(queue))["counts"]["failed"] == 1
    bird_model.representative_images.assert_not_awaited()
    await monitor.control(queue, "retry", "ops")
    bird_model.classify.return_value = ((birds.UNKNOWN, "小鸟", False), None)
    assert await review_ambiguous(queue) == (1, [])
    assert not await govern(queue)
    assert await review_ambiguous(queue) == (0, [])
    bird_model.representative_images.assert_awaited_once()
    assert (await review_queue(queue))['items'][0]['error_code'] == 'insufficient'
    assert not await reconcile_existing(queue)
    assert (await monitor.snapshot(queue))["counts"]["review"] == 2


@pytest.mark.asyncio
async def test_technical_failure_queue_and_manual_review(queue, monkeypatch):
    async with queue.write() as db:
        db.add(XhsNote(note_id="broken", title="小鸟", desc=""))
    await govern(queue)
    detail = {"code": "evidence_mismatch", "message": "模型判断缺少有效原文依据",
              "response_excerpt": "返回摘要", "source_excerpt": "我家玄凤飞走了"}
    monkeypatch.setattr(bird_model, "classify", AsyncMock(return_value=(None, detail)))
    completed, errors = await review_ambiguous(queue)
    assert completed == 0 and errors[0]["code"] == "evidence_mismatch"
    monkeypatch.setenv("BIRD_GOVERNANCE_TOKEN", "review-token")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get("/api/internal/governance/review-queue")).status_code == 403
        client.headers["Authorization"] = "Bearer review-token"
        response = await client.get("/api/internal/governance/review-queue")
        assert response.status_code == 200
        item = response.json()["items"][0]
        assert item["error_code"] == "evidence_mismatch" and item["source_text"]
        saved = await client.post("/api/internal/governance/review", json={
            "operator": "ops", "items": [{"platform": item["platform"], "kind": item["kind"],
            "record_id": item["record_id"], "category": birds.LOST, "reward": "有偿", "resolved": True,
            "updated_at": item["updated_at"], "source_ts": item["source_ts"]}],
        })
        assert saved.status_code == 200 and saved.json()["success"] == 1
        assert (await client.get("/api/internal/governance/review-queue")).json()["total"] == 0
    async with queue.sessions() as db:
        row = await db.get(XhsNote, item["record_id"])
        assert row.bird_method == "人工复核" and not row.bird_review
        assert row.bird_category == birds.LOST and row.bird_reward == "有偿" and row.bird_ai_status is None
        assert "运营后台人工复核" in row.bird_details
        assert row.lead_status == 'resolved' and '已解决' in row.bird_tags
        assert json.loads(row.bird_details)['manual_review']['new']['resolved']


@pytest.mark.parametrize('text', ['尽快找到失主', '希望找到主人了', '还没找到主人', '找到主人了接走',
    '捡到归还给原主人有偿', '找到新主人了', '已归还吗？', '已找回，但又飞走了', '#找到主人了[话题]#'])
def test_appeals_are_not_closed(text):
    assert not birds.resolution_evidence(text)


@pytest.mark.asyncio
async def test_reconcile_closed_and_preserve_event(queue):
    async with queue.write() as db:
        for key, text, category in [('1', '看到一只鹦鹉，终于找到了真正的主人', birds.UNKNOWN),
                                    ('2', '捡到小鸟，主人已经接走了', birds.FOUND),
                                    ('3', '玄凤鹦鹉已归还', birds.LOST)]:
            row = XhsNote(note_id=key, desc=text, bird_category=category, bird_revision=birds.REVISION,
                          bird_method='规则', bird_checked_ts=0, last_modify_ts=0,
                          bird_reward='有偿' if category == birds.LOST else None)
            db.add(row)
    assert (await reconcile_existing(queue, batch=1))['已解决'] == 3
    assert not await reconcile_existing(queue)
    async with queue.sessions() as db:
        rows = (await db.scalars(select(XhsNote).order_by(XhsNote.id))).all()
        assert [row.bird_category for row in rows] == [birds.SEEN, birds.FOUND, birds.LOST]
        assert all(row.lead_status == 'resolved' and not row.bird_review for row in rows)
        assert rows[-1].bird_reward == '有偿'


@pytest.mark.asyncio
async def test_vision_only_for_ambiguous_text(queue, monkeypatch):
    async with queue.write() as db:
        db.add(XhsNote(note_id='photo', title='小鸟'))
    await govern(queue)
    monkeypatch.setattr(bird_model, 'representative_images', AsyncMock(return_value=['image']))
    monkeypatch.setattr(bird_model, 'classify', AsyncMock(side_effect=[
        ((birds.OTHER, '小鸟', False), None), ((birds.FOUND, '图中有捡拾告示', True), None)]))
    assert await review_ambiguous(queue) == (1, [])
    assert bird_model.classify.await_args.kwargs['images'] == ['image']
    async with queue.sessions() as db:
        row = await db.scalar(select(XhsNote))
        assert not row.bird_review and row.bird_category == birds.FOUND


@pytest.mark.asyncio
async def test_model_text_boundary(monkeypatch):
    monkeypatch.setenv("BIRD_MODEL_KEY", "test")
    monkeypatch.setenv("BIRD_MODEL_BASE_URL", bird_model.BASE)
    monkeypatch.setenv("BIRD_MODEL_ID", "doubao-seed-test")

    def respond(request):
        assert "13812345678" not in request.content.decode()
        answer = {"category": birds.FOUND, "evidence": "编造的引文", "certain": True}
        return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": json.dumps(answer)}}]})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        answer, error = await bird_model.classify(client, {"title": "我捡到小鸟，电话13812345678"}, "content")
        assert answer is None and error["code"] == "evidence_mismatch" and "依据" in error["message"]


@pytest.mark.asyncio
async def test_model_accepts_normalized_evidence(monkeypatch):
    monkeypatch.setenv("BIRD_MODEL_KEY", "test")
    monkeypatch.setenv("BIRD_MODEL_BASE_URL", bird_model.BASE)
    monkeypatch.setenv("BIRD_MODEL_ID", "doubao-seed-test")

    def respond(request):
        answer = {"category": birds.LOST, "evidence": "我家玄凤飞走了" * 8, "certain": True}
        return httpx.Response(200, json={"choices": [{"finish_reason": "stop", "message": {"content": json.dumps(answer)}}]})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        answer, error = await bird_model.classify(client, {"title": "我家玄凤飞走了！" * 8}, "content")
        assert answer and answer[0] == birds.LOST and len(answer[1]) == 40 and error is None
        answer, error = await bird_model.classify(client, {"title": "我家玄凤飞走了！" * 7}, "content")
        assert not answer and error['code'] == 'evidence_mismatch'


@pytest.mark.parametrize("text, expected", [
    ("有没有人捡到我的鹦鹉？麻烦收留一下", birds.LOST),
    ("我家玄凤飞走了，附近好心人捡到请联系我", birds.LOST),
    ("鹦鹉领养，同学路上捡的虎皮，宿舍养不了", birds.FOUND),
    ("在公园发现一只走失的虎皮鹦鹉，没抓到", birds.SEEN),
    ("谁家的玄凤，没抓到，还在树上", birds.SEEN),
    ("谁的鸟？在楼下捡到的，脚上有绿环", birds.FOUND),
    ("家里飞进来一只八哥", birds.SEEN),
    ("小区门口发现的鹦鹉，带回家了，很亲人，会跟着人飞来飞去", birds.FOUND),
    ("动物园遛娃详细攻略，捡到一只小鸟玩偶", birds.OTHER),
    ("请问我家文鸟怎么喂", birds.HELP),
    ("自养珍珠鸟因搬家找领养", birds.ADOPT),
    ("【寻鸟启事】我在《云养鹦鹉》发寻鸟启事", birds.OTHER),
    ("我家玄凤飞走了，结果今天又捡到一只别人的鸟", birds.UNKNOWN),
    ("", birds.UNKNOWN),
])
def test_bird_direction(text, expected):
    assert birds.classify(text, False, birds.ExampleClassifier([]))[0] == expected


def test_finder_attributes_and_history():
    row = {"title": "白团子", "desc": "昨天在杭州西湖边捡到一只玄风鹦鹉，已经带回家，找失主，怎么喂？",
           "time": 1797747349000, "ip_location": "陕西"}
    active = birds.annotate(row, "xhs", False, birds.ExampleClassifier([]))
    assert active["bird_species"] == "玄凤" and active["bird_category"] == birds.FOUND
    assert "寻找主人" in active["bird_tags"] and "求助" in active["bird_tags"]
    facts = json.loads(active["bird_details"])
    assert facts["事件城市"] == "杭州市" and facts["推定日期"] == "2026-12-19"
    row["desc"] = "三年前捡到一只玄风鹦鹉，已经被收养"
    old = birds.annotate(row, "xhs", False, birds.ExampleClassifier([]))
    assert old["bird_category"] == birds.FOUND and old["bird_priority"] < active["bird_priority"]


@pytest.mark.asyncio
async def test_existing_and_new_posts_comments_export_and_review(queue, monkeypatch):
    tid, _ = await start(queue, monkeypatch, targets=["鸟"])
    post = {"note_id": "raw", "desc": "已收留一只玄凤，等待主人认领", "bird_category": "丢失寻鸟"}
    assert await task_mapping.save("xhs", post)
    async with queue.write() as db:
        db.add(XhsNoteComment(note_id="raw", comment_id="other", content="我昨天也在这里看到了"))
        db.add(XhsNoteComment(note_id="raw", comment_id="reply", content="楼主已经找到主人了"))
        db.add(XhsNote(note_id="old", title="三年前捡到一只玄凤，已被收养"))
    assert (await govern(queue)).total() == 4
    assert not await govern(queue)
    async with queue.sessions() as db:
        comments = list(await db.scalars(select(XhsNoteComment).order_by(XhsNoteComment.id)))
        assert comments[0].bird_category == birds.SEEN
        assert comments[1].bird_review
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        params = {"bird_category": birds.FOUND, "priority_first": True, "deduplicate": True}
        url = "/api/data/records"
        data = (await client.get(url, params=params)).json()
        assert data["total"] == 2
        row = data["items"][0]
        assert row["note_id"] == "raw" and row["lead_status"] == "pending" and row["content_version"] == 1
        assert "bird_input_hash" not in row and "bird_checked_ts" not in row
        exported = await client.get(f"/api/tasks/{tid}/export", params={**params, "format": "json"})
        assert exported.json() == [row]
        path = f"{url}/xhs/content/{row['id']}/category"
        decision = {"category": birds.SEEN, "updated_at": row["bird_updated_at"],
                    "source_ts": row["last_modify_ts"], "reason": "图文补充为现场目击"}
        assert (await client.post(path, json=decision)).status_code == 200
        assert (await client.post(path, json=decision)).status_code == 409
        assert not await govern(queue)
        assert not await task_mapping.save("xhs", {**post, "desc": "捡到一只鹦鹉，已被认领"})
        assert (await govern(queue)).total() == 1
        changed = (await client.get(url, params={"bird_review": True})).json()["items"][0]
        assert changed["bird_category"] == birds.SEEN and changed["bird_method"] == "人工复核"
        assert "原文已更新" in changed["bird_tags"] and changed["lead_status"] == "review"
