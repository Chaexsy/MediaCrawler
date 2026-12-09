"""Account switch and risk regression tests against the normal repository/API paths."""
import asyncio
import json
from datetime import timedelta
from uuid import uuid4
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select

from tests.test_task_queue import repo, draft
from api.schemas.tasks import SwitchAccountRequest, RiskReviewRequest
from api.services.account_switch import switch_account
from api.services import account_risk
from api.services.task_store import utcnow
from database import task_models as m, task_mapping as ctx
from tools.request_guard import RequestGuard, AccountCoolingDown


async def account(repo, platform="xhs"):
    async with repo.write() as db:
        row = repo.new_account("新账号", platform, "qrcode")
        db.add(row)
    return row


def request(task, account_id, **values):
    return SwitchAccountRequest(account_id=account_id, request_id=uuid4(),
        expected_fingerprint=task["config_fingerprint"],
        expected_checkpoint_version=task["checkpoint_version"], **values)


@pytest.mark.asyncio
async def test_switch_preserves_round_deadlines_results_and_attribution(repo, monkeypatch):
    task = await draft(repo, start_page=3, headless=True)
    assert task["storage"]["headless"] is False
    await repo.action(task["task_id"], "start")
    first = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", first["lease_token"])
    await ctx.save("xhs", {"note_id": "old", "source_keyword": "第一"})
    await repo.finish(first["lease_token"], "completed")
    second = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", second["lease_token"])
    await ctx.save("xhs", {"note_id": "second", "source_keyword": "第二"})
    await ctx.checkpoint("search", page=14, cursor="old", search_id="old-session")
    await ctx.checkpoint("comments", "second", cursor="old-comment")
    await repo.action(task["task_id"], "pause")
    await repo.finish(second["lease_token"], "interrupted")
    before = await repo.get_task(task["task_id"])
    new = await account(repo)
    req = request(before, new.account_id)
    switched = await switch_account(repo, task["task_id"], req)
    assert switched["status"] == "paused"
    assert switched["started_at"] == before["started_at"]
    assert switched["run_number"] == before["run_number"]
    assert switched["content_count"] == 2
    assert switched["shards"][0]["status"] == "completed"
    assert switched["shards"][0]["account_id"] == first["account_id"]
    assert switched["shards"][1]["current_page"] == 3
    assert switched["shards"][1]["current_search_id"] is None
    assert await switch_account(repo, task["task_id"], req) == switched
    await repo.action(task["task_id"], "resume")
    claim = await repo.claim_shard("worker")
    assert claim["account_id"] == new.account_id
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    assert await ctx.progress("comments", "second") == {}
    assert await ctx.progress("detail", "second")
    assert not await ctx.save("xhs", {"note_id": "second"})
    assert await ctx.save("xhs", {"comment_id": "comment", "note_id": "second"}, True)
    async with repo.sessions() as db:
        original = await db.scalar(select(m.CrawlerTaskContentMap).where(m.CrawlerTaskContentMap.content_id == "second"))
        comment = await db.scalar(select(m.CrawlerTaskCommentMap))
        assert original.account_id == second["account_id"]
        assert comment.account_id == new.account_id


@pytest.mark.asyncio
async def test_switch_rejects_active_lease_wrong_platform_stale_version_and_busy_account(repo):
    task = await draft(repo)
    new = await account(repo)
    await repo.action(task["task_id"], "start")
    claim = await repo.claim_shard("worker")
    with pytest.raises(ValueError, match="退出"):
        await switch_account(repo, task["task_id"], request(task, new.account_id))
    await repo.action(task["task_id"], "pause")
    await repo.finish(claim["lease_token"], "interrupted")
    task = await repo.get_task(task["task_id"])
    wrong = await account(repo, "dy")
    with pytest.raises(ValueError, match="平台"):
        await switch_account(repo, task["task_id"], request(task, wrong.account_id))
    stale = request(task, new.account_id).model_copy(update={"expected_checkpoint_version": 999})
    with pytest.raises(ValueError, match="变化"):
        await switch_account(repo, task["task_id"], stale)
    other = await draft(repo, account_ids=[new.account_id])
    await repo.action(other["task_id"], "start")
    await repo.claim_shard("worker")
    with pytest.raises(ValueError, match="使用中"):
        await switch_account(repo, task["task_id"], request(task, new.account_id))


@pytest.mark.asyncio
async def test_concurrent_switch_and_reused_request_conflict(repo):
    task = await draft(repo)
    task = await repo.action(task["task_id"], "pause")
    accounts = [await account(repo), await account(repo)]
    requests = [request(task, a.account_id) for a in accounts]
    results = await asyncio.gather(*(switch_account(repo, task["task_id"], r) for r in requests), return_exceptions=True)
    assert sum(isinstance(r, ValueError) for r in results) == 1
    winner = next(i for i, r in enumerate(results) if isinstance(r, dict))
    changed = requests[winner].model_copy(update={"account_id": accounts[1-winner].account_id})
    with pytest.raises(ValueError, match="请求编号"):
        await switch_account(repo, task["task_id"], changed)


@pytest.mark.asyncio
async def test_risk_blocks_all_tasks_survives_switch_and_login_success(repo, monkeypatch):
    task = await draft(repo)
    aid = task["account_ids"][0]
    other = await draft(repo, account_ids=[aid])
    await repo.action(task["task_id"], "start")
    await repo.action(other["task_id"], "start")
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    event = await account_risk.record(repo, aid, "verification", "等待验证", task_id=task["task_id"], retain_session=True)
    await ctx.login_state(True)
    assert (await repo.get_task(task["task_id"]))["risk_blocked"]
    assert (await repo.get_task(other["task_id"]))["status"] == "paused"
    await repo.action(task["task_id"], "pause")
    await repo.finish(claim["lease_token"], "interrupted")
    new = await account(repo)
    current = await repo.get_task(task["task_id"])
    switched = await switch_account(repo, task["task_id"], request(current, new.account_id))
    assert switched["risk_blocked"]
    with pytest.raises(ValueError, match="风险"):
        await repo.action(task["task_id"], "resume")
    assert await repo.claim_shard("next") is None
    await account_risk.resolve(repo, aid, "人工确认完成", event_id=event)
    await repo.action(task["task_id"], "resume")
    assert (await repo.claim_shard("next"))["account_id"] == new.account_id


@pytest.mark.asyncio
async def test_penalty_deadline_does_not_automatically_clear(repo):
    task = await draft(repo)
    aid = task["account_ids"][0]
    await account_risk.record(repo, aid, "restricted", "平台限制", restriction_until=utcnow()+timedelta(days=1))
    with pytest.raises(ValueError, match="期限"):
        await account_risk.resolve(repo, aid, "检查")
    async with repo.write() as db:
        event = await db.scalar(select(m.CrawlerRiskEvent))
        event.restriction_until = utcnow()-timedelta(seconds=1)
    assert (await repo.get_task(task["task_id"]))["risk_blocked"]
    assert await repo.claim_shard("worker") is None
    await account_risk.resolve(repo, aid, "已到期，人工核对平台状态")
    assert not (await repo.get_task(task["task_id"]))["risk_blocked"]


@pytest.mark.asyncio
async def test_operator_can_correct_registered_deadline_with_history(repo):
    task = await draft(repo)
    aid = task["account_ids"][0]
    await account_risk.record(repo, aid, "restricted", "初次登记", restriction_until=utcnow()+timedelta(days=1))
    await account_risk.record(repo, aid, "restricted", "按平台通知更正", restriction_until=utcnow()-timedelta(seconds=1), evidence={"source": "operator"})
    rows = await account_risk.events(repo, aid)
    assert len(rows) == 2
    assert any(row["state"] == "review" and row["resolved_at"] for row in rows)
    await account_risk.resolve(repo, aid, "人工核对完成")
    assert not (await repo.get_task(task["task_id"]))["risk_blocked"]


@pytest.mark.asyncio
async def test_rate_limit_is_manual_pause_with_retry_after(repo, monkeypatch):
    task = await draft(repo)
    await repo.action(task["task_id"], "start")
    claim = await repo.claim_shard("worker")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    guard = RequestGuard()
    with pytest.raises(AccountCoolingDown):
        await guard.limited("120")
    await repo.finish(claim["lease_token"], "cooling_down")
    current = await repo.get_task(task["task_id"])
    assert current["status"] == "paused" and current["risk_blocked"]
    assert current["risk_events"][0]["restriction_until"]
    assert await repo.claim_shard("worker") is None


@pytest.mark.asyncio
async def test_three_platforms_use_shared_native_launch(monkeypatch):
    import config
    from tools import browser_environment as environment
    from media_platform.xhs.core import XiaoHongShuCrawler
    from media_platform.douyin.core import DouYinCrawler
    from media_platform.weibo.core import WeiboCrawler
    monkeypatch.setattr(config, "SAVE_LOGIN_STATE", True)
    chromium = AsyncMock()
    for crawler in (XiaoHongShuCrawler(), DouYinCrawler(), WeiboCrawler()):
        await crawler.launch_browser(chromium, None, "obsolete-agent", headless=True)
        kwargs = chromium.launch_persistent_context.await_args.kwargs
        assert kwargs["headless"] is False
        assert kwargs["viewport"] == {"width": 1280, "height": 800}
        assert kwargs["timezone_id"] == "Asia/Shanghai"
        assert "user_agent" not in kwargs and "channel" not in kwargs
