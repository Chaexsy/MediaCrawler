"""Search terms select requests, while time/place, identity and quota control admission."""

import json
from datetime import datetime, timedelta

import pytest
from sqlalchemy import select

from api.services import task_results
from database import task_mapping as ctx, task_models as m
from tests.test_task_queue import repo, draft


MISSED_NOTES = [
    ("6b12d0370000000015025093", "找鸟主人"),
    ("6b12c597000000001203a6ee", "村民田间捡到长着猴脸的幼鸟，原来是草鸮。"),
    ("6b12c07f000000001600a013", "捡到的小鹦鹉好可爱呀"),
    ("6b12bea5000000000401cfce", "今日奇事，在学校还能捡到鹦鹉"),
    ("6b12a858000000000d0065cd", "鹦鹉根据脚环上的电话联系主人取走，这只是一个姐姐前天飞走的六只鹦鹉里面其中一只。"),
    ("6b128efe000000000202c95c", "捡到了一只鸽子🐦"),
    ("6b128b43000000000d0304fa", "阿姨捡到一只鸟，下沙有人丢鸟了吗！"),
    ("6b122ee3000000001600a043", "鸟妈已经前前后后捡到三只鸟了…"),
    ("no-literal-match", "今日记录"),
]


@pytest.mark.parametrize("platform", ["xhs", "dy", "wb", "tieba"])
@pytest.mark.parametrize("mode", ["search", "detail", "creator"])
@pytest.mark.asyncio
async def test_platform_admission_and_replay(repo, monkeypatch, platform, mode):
    filters = {"published_within": "7", "city": "佛山"}
    if mode == "search":
        filters.update(keyword_operator="any", keyword_groups=[
            {"operator": "all", "terms": ["小鸟", "收留"]},
            {"operator": "all", "terms": ["小鸡", "主人"]},
        ])
    async with repo.write() as db:
        accounts = [repo.new_account(f"QA {i}", platform, "qrcode") for i in range(2)]
        db.add_all(accounts)
    task = await draft(
        repo, platform=platform, crawler_type=mode, targets=["target-one", "target-two"],
        filters=filters, account_ids=[a.account_id for a in accounts],
        content_limit=len(MISSED_NOTES) + 1, comment_limit=len(MISSED_NOTES),
    )
    tid = task["task_id"]
    await repo.action(tid, "start")
    first = await repo.claim_shard("first")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", first["lease_token"])
    anchor = datetime.fromisoformat((await repo.get_task(tid))["started_at"])
    time_key = {"xhs": "time", "tieba": "publish_time"}.get(platform, "create_time")
    content_key = ctx.TABLES[platform][2]

    def item(identity, title, days=1, location="佛山·西海小学"):
        published = anchor - timedelta(days=days)
        timestamp = published.isoformat() if platform == "tieba" else int(
            published.timestamp() * (1000 if platform == "xhs" else 1)
        )
        return {
            content_key: identity, "title": title, "desc": "今日记录", "content": "今日记录",
            "tag_list": "生活", time_key: timestamp, "location": location,
            "source_keyword": first["target"],
        }

    metrics = ctx.begin_page()
    assert not await ctx.save(platform, item("old", "过期记录", days=8))
    assert not await ctx.save(platform, item("elsewhere", "异地记录", location="广州"))
    assert not await ctx.save(platform, {content_key: "old", "comment_id": "orphan"}, True)
    for identity, title in MISSED_NOTES:
        assert await ctx.save(platform, item(identity, title))
        assert await ctx.save(platform, {content_key: identity, "comment_id": identity}, True)
    assert metrics == {"saved": 9, "duplicates": 0, "time": 1, "location": 1, "unavailable": 0}
    await ctx.checkpoint("search" if mode == "search" else "creator", page=2, completed_page=1, metrics=metrics)
    await repo.finish(first["lease_token"], "completed")
    second = await repo.claim_shard("second")
    assert second["account_id"] != first["account_id"]
    monkeypatch.setenv("MEDIACRAWLER_LEASE", second["lease_token"])
    for identity, title in MISSED_NOTES:
        assert not await ctx.save(platform, {**item(identity, title), "source_keyword": second["target"]})
        assert not await ctx.save(platform, {content_key: identity, "comment_id": identity}, True)
    assert await ctx.save(platform, item("quota-last", "最后一条"))
    assert not await ctx.save(platform, item("over-quota", "超过配额"))
    await repo.finish(second["lease_token"], "completed")
    async with repo.write() as db:
        (await db.get(m.CrawlerTask, tid)).total_quota = None
    await repo.action(tid, "run")
    replay = await repo.claim_shard("next-round")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", replay["lease_token"])
    assert (await ctx.progress("detail", MISSED_NOTES[0][0]))["done"]
    assert not await ctx.save(platform, item(*MISSED_NOTES[0]))
    current = await repo.get_task(tid)
    assert (current["content_count"], current["comment_count"]) == (10, 9)
    async with repo.sessions() as db:
        mapping = await db.scalar(select(m.CrawlerTaskContentMap).where(
            m.CrawlerTaskContentMap.task_id == tid,
            m.CrawlerTaskContentMap.content_id == MISSED_NOTES[0][0],
        ))
        assert (mapping.shard_id, mapping.account_id) == (first["shard_id"], first["account_id"])
    query, fields = task_results.statement(platform, "content", tid)
    exported = b"".join([part async for part in task_results.export(repo, query, fields, "json")])
    rows = json.loads(exported)
    assert len(rows) == 10 and rows[-1]["source_keyword"] == first["target"]
    messages = [log["message"] for log in await repo.logs(tid)]
    assert any("时间排除 1，地点排除 1，详情未获取 0" in message for message in messages)
    assert not any("关键词筛选" in message or "关键词过滤" in message for message in messages)
