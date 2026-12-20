"""Grouped search, fixed relative windows, city selection and safe task editing."""

import asyncio
from datetime import datetime, timedelta, timezone
from itertools import product

import httpx
import pytest
from sqlalchemy import func, select

from api.main import app
from api.schemas.tasks import TaskCreateRequest, TaskUpdateRequest
from api.services.task_service import TaskService
from api.services import task_results
from config.task_filters import rejection_reason, search_queries
from database import task_mapping as ctx, task_models as m
from tests.test_task_queue import repo, draft, seed_account

GROUPS = [
    {"operator": "all", "terms": ["鹦鹉", "主人"]},
    {"operator": "all", "terms": ["小鸟", "收留"]},
    {"operator": "all", "terms": ["小鸡", "主人"]},
]


def test_search_expression_does_not_restrict_admission():
    words = ["鹦鹉", "主人", "小鸟", "收留", "小鸡"]
    for values in product((False, True), repeat=5):
        present = {word for word, included in zip(words, values) if included}
        reason = rejection_reason(
            "xhs",
            {"title": " ".join(present)},
            {"keyword_groups": GROUPS, "keyword_operator": "any"},
            [],
        )
        assert reason is None
    assert search_queries([], {"keyword_groups": GROUPS}) == [
        "鹦鹉 主人",
        "小鸟 收留",
        "小鸡 主人",
    ]
    groups = [
        {"operator": "any", "terms": ["鹦鹉", "小鸟"]},
        {"operator": "any", "terms": ["主人", "收留"]},
    ]
    filters = {"keyword_groups": groups, "keyword_operator": "all"}
    assert search_queries([], filters) == ["鹦鹉", "小鸟"]
    assert rejection_reason("xhs", {"desc": "小鸟被收留"}, filters, []) is None
    assert rejection_reason("xhs", {"title": "小鸟"}, filters, []) is None
    filters["keyword_groups"] = [*groups, {"operator": "all", "terms": ["佛山", "寻主"]}]
    assert search_queries([], filters) == ["佛山 寻主"]


@pytest.mark.parametrize("period", ["1", "7", "30", "180", "365"])
@pytest.mark.parametrize("platform", ["xhs", "dy", "tieba", "wb"])
def test_relative_time_exact_boundaries(period, platform):
    anchor = datetime(2026, 11, 28, 10, 30, tzinfo=timezone.utc)
    cutoff = anchor - timedelta(days=int(period))
    key = {"xhs": "time", "tieba": "publish_time"}.get(platform, "create_time")
    for published, admitted in (
        (cutoff, True),
        (cutoff - timedelta(seconds=1), False),
        (anchor, True),
        (anchor + timedelta(seconds=1), False),
    ):
        value = (
            published.isoformat()
            if platform == "tieba"
            else published.timestamp() * (1000 if platform == "xhs" else 1)
        )
        assert (
            rejection_reason(
                platform, {key: value}, {"published_within": period}, [], reference_time=anchor
            )
            is None
        ) == admitted
    assert (
        rejection_reason(platform, {}, {"published_within": period}, [], reference_time=anchor)
        == "发布时间"
    )


@pytest.mark.parametrize(
    "filters",
    [
        {"published_within": "90"},
        {"published_within": 7},
        {"published_within": "7", "date_from": "2026-11-01"},
        {"published_within": "7", "time_range": "7"},
        {"keyword_groups": []},
        {"keyword_groups": "鹦鹉"},
        {"keyword_groups": [{"operator": "xor", "terms": ["a"]}]},
        {"keyword_groups": [{"operator": "all", "terms": []}]},
        {"keyword_groups": [{"operator": "all", "terms": [" "]}]},
        {"keyword_groups": [{"operator": "all", "terms": ["a,b"]}]},
        {"keyword_groups": [{"operator": "all", "terms": ["a"] * 21}]},
        {"city": "佛山市", "city_code": "bad"},
        {"city": "深圳市", "city_code": "440600"},
    ],
)
def test_invalid_query_configuration(filters):
    with pytest.raises(ValueError):
        TaskCreateRequest(platform="xhs", targets=["a"], filters=filters)


def test_city_aliases_and_legacy_filters():
    filters = {"city": "佛山市", "city_code": "440600"}
    assert rejection_reason("xhs", {"location": "佛山·西海小学"}, filters, []) is None
    assert rejection_reason("xhs", {"title": "佛山市活动"}, filters, []) is None
    assert rejection_reason("xhs", {"ip_location": "佛山市"}, filters, []) == "城市或地点"
    assert rejection_reason("xhs", {"location": "西海小学"}, {"city": "西海小学"}, []) is None
    assert (
        rejection_reason(
            "xhs", {"title": "鹦鹉主人"}, {"keyword_operator": "all"}, ["鹦鹉", "主人"]
        )
        is None
    )
    assert search_queries(["鹦鹉", "主人"], {"keyword_operator": "all"}) == ["鹦鹉 主人"]
    assert search_queries(["鹦鹉", "主人"], {}) == ["鹦鹉", "主人"]


@pytest.mark.asyncio
async def test_group_shards_admission_and_window_resume(repo, monkeypatch):
    task = await TaskService(repo).create(
        TaskCreateRequest(
            account_ids=[await seed_account(repo)],
            platform="xhs",
            filters={
                "keyword_groups": GROUPS,
                "keyword_operator": "any",
                "published_within": "7",
            },
            content_limit=3,
        )
    )
    assert [s["target"] for s in task["shards"]] == ["鹦鹉 主人", "小鸟 收留", "小鸡 主人"]
    await repo.action(task["task_id"], "start")
    first = await repo.claim_shard("w1")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", first["lease_token"])
    started = (await repo.get_task(task["task_id"]))["started_at"]
    stamp = (datetime.fromisoformat(started) - timedelta(hours=1)).timestamp() * 1000
    assert await ctx.save("xhs", {"note_id": "broader-match", "title": "鹦鹉收留", "time": stamp})
    assert await ctx.save("xhs", {"note_id": "one", "title": "鹦鹉主人", "time": stamp})
    await repo.action(task["task_id"], "pause")
    await repo.finish(first["lease_token"], "interrupted")
    await repo.action(task["task_id"], "resume")
    resumed = await repo.claim_shard("w1")
    assert (await repo.get_task(task["task_id"]))["started_at"] == started
    monkeypatch.setenv("MEDIACRAWLER_LEASE", resumed["lease_token"])
    assert not await ctx.save("xhs", {"note_id": "one", "title": "小鸟收留", "time": stamp})
    assert await ctx.save("xhs", {"note_id": "two", "title": "小鸡主人", "time": stamp})
    assert await ctx.full("content")


def update_request(task, **changes):
    values = dict(
        name=task["name"],
        platform=task["platform"],
        targets=task["targets"],
        account_ids=task["account_ids"],
        filters=task["filters"],
        expected_fingerprint=task["config_fingerprint"],
        content_limit=10,
    )
    return TaskUpdateRequest(**{**values, **changes})


@pytest.mark.asyncio
async def test_edit_retains_results_and_rebuilds_shards(repo, monkeypatch):
    task = await draft(repo, targets=["first"])
    tid = task["task_id"]
    await repo.action(tid, "start")
    claim = await repo.claim_shard("w1")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", claim["lease_token"])
    assert await ctx.save(
        "xhs", {"note_id": "keep", "title": "historical", "source_keyword": "historical"}
    )
    assert await ctx.save(
        "xhs",
        {"note_id": "keep", "comment_id": "keep-comment", "content": "saved comment"},
        True,
    )
    await ctx.checkpoint("search", page=3)
    request = update_request(
        task,
        name="edited",
        filters={"keyword_groups": GROUPS, "published_within": "30"},
        start_page=2,
    )
    with pytest.raises(ValueError, match="暂停或停止"):
        await TaskService(repo).update(tid, request)
    await repo.action(tid, "stop")
    with pytest.raises(ValueError):
        await TaskService(repo).update(tid, request)
    await repo.finish(claim["lease_token"], "interrupted")
    edited = await TaskService(repo).update(tid, request)
    assert edited["status"] == "draft" and edited["content_count"] == 1
    assert edited["unassigned_stored_content_count"] == edited["unassigned_stored_comment_count"] == 1
    assert all(s["stored_content_count"] == s["stored_comment_count"] == 0 for s in edited["shards"])
    assert edited["started_at"] is None and edited["checkpoint_version"] == 0
    assert len(edited["shards"]) == 3 and all(s["current_page"] == 2 for s in edited["shards"])
    assert claim["shard_id"] not in [s["shard_id"] for s in edited["shards"]]
    for kind in ("content", "comments"):
        for keyword in (None, "historical"):
            query, fields = task_results.statement(
                "xhs", kind, tid, keyword=keyword, account_id=claim["account_id"]
            )
            assert (await task_results.results(repo, query, 10, 0))["total"] == 1
            exported = b"".join(
                [part async for part in task_results.export(repo, query, fields, "json")]
            )
            assert b"keep" in exported
    async with repo.sessions() as db:
        assert (
            await db.scalar(
                select(func.count())
                .select_from(m.CrawlerTaskContentMap)
                .where(m.CrawlerTaskContentMap.task_id == tid)
            )
            == 1
        )
        assert (
            await db.scalar(
                select(func.count())
                .select_from(m.CrawlerCheckpoint)
                .where(m.CrawlerCheckpoint.task_id == tid)
            )
            == 0
        )
    with pytest.raises(ValueError, match="已被修改"):
        await TaskService(repo).update(tid, request)
    with pytest.raises(ValueError, match="原平台"):
        await TaskService(repo).update(tid, update_request(edited, platform="dy"))
    await repo.action(tid, "start")
    again = await repo.claim_shard("w2")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", again["lease_token"])
    assert not await ctx.save(
        "xhs",
        {
            "note_id": "keep",
            "title": "鹦鹉主人",
            "time": datetime.now(timezone.utc).timestamp() * 1000 - 2000,
        },
    )


@pytest.mark.asyncio
async def test_edit_racing_start_is_atomic(repo):
    task = await draft(repo)
    result = await asyncio.gather(
        TaskService(repo).update(task["task_id"], update_request(task, name="new")),
        repo.action(task["task_id"], "start"),
        return_exceptions=True,
    )
    current = await repo.get_task(task["task_id"])
    assert current["status"] == "queued"
    assert current["name"] == ("采集" if isinstance(result[0], ValueError) else "new")


@pytest.mark.asyncio
async def test_city_and_edit_api(repo):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        cities = await client.get("/api/config/cities", params={"q": "佛山"})
        assert cities.status_code == 200 and cities.json() == [
            {"code": "440600", "name": "佛山市", "province": "广东省"}
        ]
        assert (await client.get("/api/config/cities", params={"q": "北京"})).json()[0][
            "name"
        ] == "北京市"
        assert (
            await client.get("/api/config/cities", params={"q": "没有这个城市"})
        ).json() == []
        task = await draft(repo)
        request = update_request(
            task,
            filters={
                "city": "佛山市",
                "city_code": "440600",
                "published_within": "365",
                "keyword_groups": GROUPS,
            },
        )
        response = await client.patch(
            "/api/tasks/" + task["task_id"], json=request.model_dump(mode="json")
        )
        assert (
            response.status_code == 200
            and response.json()["filters"]["published_within"] == "365"
        )
        assert (
            await client.patch(
                "/api/tasks/" + task["task_id"], json=request.model_dump(mode="json")
            )
        ).status_code == 409
