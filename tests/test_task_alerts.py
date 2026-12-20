"""Offline replays of a terminal XHS page and the worker-to-DingTalk handoff."""

import asyncio
import json
import os
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from sqlalchemy import select

import config
from api.services import account_risk, media_store, task_child, task_notice, task_service, task_store
from api.services.task_errors import GENERIC_RESPONSE_ERROR
from database import task_mapping as ctx, task_models as m
from media_platform.xhs.client import XiaoHongShuClient
from media_platform.xhs.core import XiaoHongShuCrawler
from media_platform.xhs.exception import DataFetchError
from tests.test_mobile_verification import robot
from tests.test_request_controls import start
from tests.test_task_queue import repo
from tools.request_guard import RequestGuard, manual_confirmation


def search_client(body):
    client = XiaoHongShuClient(headers={}, cookie_dict={}, playwright_page=None)
    client._pre_headers = AsyncMock(return_value={})
    client.request_guard.send = AsyncMock(return_value=httpx.Response(200, json=body))
    return client


@pytest.mark.asyncio
async def test_retry_empty_final_page_keeps_history_and_continues_next_keyword(repo, monkeypatch):
    tid, shard = await start(repo, monkeypatch, targets=["鹦鹉 捡", "鹦鹉 谁家"])
    assert await ctx.save("xhs", {"note_id": "from-page-6"})
    await ctx.checkpoint("search", page=7, completed_page=6, done=False, search_id="original", native_time="一周内")
    await repo.finish(shard["lease_token"], "failed", "旧版搜索失败", error_code="business_response")
    await repo.action(tid, "retry")
    retry = await repo.claim_shard("retry")
    assert retry["shard_id"] == shard["shard_id"] and retry["current_page"] == 7
    monkeypatch.setenv("MEDIACRAWLER_LEASE", retry["lease_token"])
    monkeypatch.setattr(config, "START_PAGE", 7)
    monkeypatch.setattr(config, "KEYWORDS", "鹦鹉 捡")
    monkeypatch.setattr(config, "XHS_SEARCH_TIME", "一周内", raising=False)
    monkeypatch.setattr(config, "SORT_TYPE", "time_descending")
    client = search_client({"code": 0, "data": {"has_more": False}, "msg": "成功", "success": True})
    crawler = MagicMock(xhs_client=client)
    await XiaoHongShuCrawler.search(crawler)
    client.request_guard.send.assert_awaited_once()
    params = json.loads(client.request_guard.send.await_args.kwargs["data"])
    assert params["page"] == 7 and params["search_id"] == "original"
    assert (await ctx.progress("search"))["done"]
    await repo.finish(retry["lease_token"], "completed")
    assert (await repo.claim_shard("next"))["target"] == "鹦鹉 谁家"
    task = await repo.get_task(tid)
    assert task["stored_content_count"] == task["run_number"] == 1 and not task["last_error"]


@pytest.mark.asyncio
@pytest.mark.parametrize("code,data,review", [
    (0, {}, False), (0, {"has_more": True}, False), (0, {"has_more": 0}, False),
    (0, {"has_more": False, "items": None}, False), (0, {"has_more": False, "items": {}}, False),
    (7, {"has_more": False}, False), (None, {"has_more": False}, False), (0, {"has_more": False}, True),
])
async def test_empty_page_exception_is_narrow(repo, monkeypatch, code, data, review):
    await start(repo, monkeypatch)
    client = search_client({"code": code, "data": data, "success": True})
    token = manual_confirmation.set(review)
    try:
        with pytest.raises(DataFetchError):
            await client.get_note_by_keyword("鹦鹉 捡")
    finally:
        manual_confirmation.reset(token)


@pytest.mark.asyncio
async def test_legacy_failure_explanation_only_with_matching_archive(repo, monkeypatch):
    from database import raw_archive

    tid, shard = await start(repo, monkeypatch, targets=["鹦鹉 捡"])
    await ctx.checkpoint("search", page=7)
    await repo.finish(shard["lease_token"], "failed", error_code="business_response")
    async with repo.write() as db:
        task = await db.get(m.CrawlerTask, tid)
        task.last_error = GENERIC_RESPONSE_ERROR
        (await db.get(m.CrawlerTaskShard, shard["shard_id"])).last_error = GENERIC_RESPONSE_ERROR
        db.add(raw_archive.RawResponse(response_id="archive", platform="xhs", task_id=tid, run_number=1,
            shard_id=shard["shard_id"], method="POST", endpoint="https://example.test/api/sns/web/v1/search/notes",
            status_code=200, source_kind="http", body_size=67, body_sha256="0" * 64, archive_path="unused",
            archive_encoding="gzip", captured_at=task.finished_at))
    monkeypatch.setattr(raw_archive, "read_archive", lambda _: ({}, b'{"success":true,"code":0,"data":{"has_more":false}}'))
    task = await repo.get_task(tid)
    assert "旧版将空末页误判" in task["last_error"] and "第 7 页" in task["shards"][0]["last_error"]
    monkeypatch.setattr(raw_archive, "read_archive", MagicMock(side_effect=OSError()))
    assert (await repo.get_task(tid))["last_error"] == GENERIC_RESPONSE_ERROR


def test_child_only_relays_public_response_error(monkeypatch, capsys):
    async def fail():
        await RequestGuard().before_request("xhs", "search")
        raise DataFetchError(message)

    monkeypatch.delenv("MEDIACRAWLER_LEASE", raising=False)
    monkeypatch.setattr(task_child, "main", fail)
    message = "小红书搜索响应缺少有效的笔记列表"
    assert task_child.run() == 39
    assert capsys.readouterr().out.strip() == "TASK_CONTEXT search " + message
    message = "private-response Cookie=secret"
    assert task_child.run() == 39
    assert capsys.readouterr().out.strip() == "TASK_CONTEXT search"


async def execute(repo, monkeypatch, shard, code, output=""):
    process = MagicMock(returncode=code)
    process.wait = AsyncMock(return_value=code)
    process.stdout.read = AsyncMock(side_effect=[output.encode(), b""])
    monkeypatch.setattr(task_service.asyncio, "create_subprocess_exec", AsyncMock(return_value=process))
    monkeypatch.setattr(task_service, "end_group", lambda *args: None)
    await task_service.TaskService(repo).execute(shard)


def alert(robot):
    robot.assert_awaited_once()
    body = json.loads(robot.await_args.args[0].content)["markdown"]
    assert "人工验证" not in body["title"] and "/verify#" not in body["text"]
    return body["text"]


@pytest.mark.asyncio
async def test_one_notice_with_page_and_public_error_after_worker_restart(repo, monkeypatch, robot):
    tid, shard = await start(repo, monkeypatch, name="鹦鹉线索｜综合采集", targets=["鹦鹉 捡"])
    await RequestGuard().before_request("xhs", "search")
    await ctx.checkpoint("search", page=7)
    reason = "小红书搜索响应缺少有效的笔记列表"
    await execute(repo, monkeypatch, shard, 39, f"private payload\nTASK_CONTEXT search {reason}\n")
    await repo.finish(shard["lease_token"], "failed", "stale")
    task = await repo.get_task(tid)
    assert task["status"] == "failed" and task["last_error"] == task["shards"][0]["last_error"]
    await asyncio.gather(task_notice.dispatch_pending(repo), task_notice.dispatch_pending(repo))
    await task_notice.dispatch_pending(repo)
    text = alert(robot)
    for value in (reason, "小红书", "搜索接口 /api/sns/web/v1/search/notes", "鹦鹉 捡", "第 7 页"):
        assert value in task["last_error"] and value in text
    assert all(s in text for s in (task["name"], "第 1 轮", "已发起 1 次请求", "重试"))
    assert "private" not in text and shard["lease_token"] not in text
    assert "通知已发送" in (await repo.logs(tid))[-1]["message"]


@pytest.mark.asyncio
@pytest.mark.parametrize("code,reason", [(45, "剩余 2.54 GiB"), (46, "MinIO"), (47, "图片下载"),
                                        (21, "登录失效"), (44, "网络"), (1, "异常中断")])
async def test_supervisor_notifies_storage_login_and_task_failure(repo, monkeypatch, robot, code, reason):
    tid, shard = await start(repo, monkeypatch, platform="dy")
    monkeypatch.setattr(media_store, "free_space_gib", lambda: 2.54)
    monkeypatch.setenv("CRAWLER_MEDIA_MIN_FREE_GIB", "6")
    await execute(repo, monkeypatch, shard, code)
    await task_notice.dispatch_pending(repo)
    text = alert(robot)
    assert reason in text and "抖音" in text
    if code == 45:
        assert "阈值 6 GiB" in text and reason in (await repo.get_task(tid))["last_error"]


@pytest.mark.asyncio
@pytest.mark.parametrize("state,title", [("rate_limited", "平台限频"), ("restricted", "账号受到限制"),
                                          ("access_check", "平台访问受限"), ("login_expired", "登录失效")])
async def test_first_risk_pause_notifies_once_even_if_worker_stops(repo, monkeypatch, robot, state, title):
    tid, shard = await start(repo, monkeypatch, platform="wb")
    guard = RequestGuard()
    await guard.before_request("wb", "detail")
    for _ in range(2):
        await guard.record(state, "请核对平台通知", status=429 if state == "rate_limited" else None,
                           until=task_store.utcnow() if state == "rate_limited" else None)
    await repo.finish(shard["lease_token"], "interrupted", "stopped")
    await task_notice.dispatch_pending(repo)
    await task_notice.dispatch_pending(repo)
    text = alert(robot)
    assert title in text and "微博" in text and "详情接口" in text
    if state == "rate_limited":
        assert "HTTP 429" in text and "限制至" in text
    assert (await repo.get_task(tid))["status"] == "paused"


@pytest.mark.asyncio
async def test_expired_session_alert_while_waiting_for_qr_no_duplicate_on_timeout(repo, monkeypatch, robot):
    tid, shard = await start(repo, monkeypatch)
    await ctx.login_state(True)
    await ctx.login_state(False)
    await task_notice.dispatch_pending(repo)
    assert "登录失效" in alert(robot) and (await repo.get_task(tid))["status"] == "awaiting_login"
    await execute(repo, monkeypatch, shard, 26)
    await task_notice.dispatch_pending(repo)
    robot.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["verification", "manual", "completed", "budget", "auto_recover"])
async def test_no_ordinary_alert_for_verification_or_expected_exit(repo, monkeypatch, robot, case):
    tid, shard = await start(repo, monkeypatch)
    if case == "verification":
        await account_risk.record(repo, shard["account_id"], "verification", "验证", task_id=tid,
                                  shard_id=shard["shard_id"], retain_session=True)
    if case == "manual":
        await repo.action(tid, "pause")
    await execute(repo, monkeypatch, shard, {"verification": 32, "manual": -15, "completed": 0,
                                             "budget": 37, "auto_recover": -9}[case])
    await task_notice.dispatch_pending(repo)
    robot.assert_not_awaited()


@pytest.mark.asyncio
async def test_dingtalk_timeout_preserves_checkpoint_and_excludes_private_text(repo, monkeypatch, robot):
    tid, shard = await start(repo, monkeypatch, name="https://example.test/?token=private")
    await ctx.checkpoint("search", page=7)
    await execute(repo, monkeypatch, shard, 39, "TASK_CONTEXT detail Cookie=private\n")
    robot.side_effect = httpx.ReadTimeout("private signed URL")
    await task_notice.dispatch_pending(repo)
    await task_notice.dispatch_pending(repo)
    task = await repo.get_task(tid)
    logs = str(await repo.logs(tid))
    assert "private" not in alert(robot) + logs + task["last_error"] and "未确认送达" in logs
    assert task["current_page"] == 7 and task["error_code"] == "business_response"


@pytest.mark.asyncio
@pytest.mark.skipif(os.getenv("MEDIACRAWLER_RUN_MYSQL_QA") != "1", reason="requires isolated MySQL")
async def test_mysql_workers_claim_one_notification(monkeypatch, authorized_test_accounts, robot):
    first, second = task_store.TaskRepository(), task_store.TaskRepository()
    assert not first.sqlite and not second.sqlite
    try:
        monkeypatch.setattr(task_store, "_repo", first)
        tid, shard = await start(first, monkeypatch)
        await asyncio.gather(*(r.finish(shard["lease_token"], "failed", "test", error_code="business_response")
                               for r in (first, second)))
        await asyncio.gather(*(task_notice.dispatch_pending(r) for r in (first, second)))
        robot.assert_awaited_once()
        async with first.sessions() as db:
            row = (await db.scalars(select(m.CrawlerEvent).where(
                m.CrawlerEvent.task_id == tid, m.CrawlerEvent.event_type == "task_notice"))).one()
            assert json.loads(row.payload_json)["delivered"]
    finally:
        await asyncio.gather(first.close(), second.close())
