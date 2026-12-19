"""One-shot, transactional merge of the three reviewed, pre-budget XHS tasks."""
import argparse
import asyncio
import hashlib
import json

from sqlalchemy import func, select

from api.schemas.tasks import TaskCreateRequest
from api.services.task_service import TaskService
from api.services.task_store import get_task_repository, report, uid
from config.task_filters import search_queries
from database import task_models as m
from database.models import XhsNote
from database.raw_models import RawResponse

NAME = "鹦鹉线索｜综合采集"
MAIN = "49835c96-d3b6-4069-9983-8949b81e579e"
EXPECTED = {
    MAIN: ("鹦鹉线索｜泛鸟昵称补漏", "paused", 3, 2023, 1707, "cbd96702175bd640be92ef203b3dea380b38b69024abac6760ca0f8d497242ba"),
    "6dae3eab-c9fe-40d4-a55d-e8329affaf64": ("鹦鹉线索｜目击收留", "stopped", 1, 0, 0, "62b64bea25fb830a26e2d403ff1afedeeb00bcfe4ec46383a4ee66374a10da03"),
    "e8157cfd-e2d3-4545-be14-ea7bc1dc898c": ("鹦鹉线索｜捡拾寻主", "draft", 0, 0, 0, "8049b270d78c016db13e55d092e8bc37b6c603c69376e9bc265ddd5d9ee274c3"),
}
REGULAR = [
    "鹦鹉 捡", "鹦鹉 谁家", "鹦鹉 谁 丢", "鹦鹉 有人 丢", "鹦鹉 寻主", "鹦鹉 认领", "鹦鹉 招领", "鹦鹉 找 主人",
    "玄凤 捡", "玄凤 认领", "玄风 寻主", "虎皮 捡",
    "鹦鹉 发现", "鹦鹉 偶遇", "鹦鹉 遇见", "鹦鹉 碰到", "鹦鹉 飞来", "鹦鹉 飞进", "鹦鹉 路上", "鹦鹉 公园",
    "鹦鹉 草丛", "玄凤 受伤", "鹦鹉 收留", "鹦鹉 带回",
    "小鸟 捡", "小鸟 认领", "小鸟 找 主人", "鸟 失主", "鸟 谁 丢", "鸟 脚环 捡", "小鸡 捡", "小鸡 主人",
]
PAIRS = [
    ["玄凤 谁家", "鹦鹉 失主"], ["玄凤 找 主人", "玄凤 寻主"], ["玄凤 失主", "虎皮 认领"],
    ["玄风 捡", "玄风 谁家"], ["鹦鹉 飞入", "玄凤 公园"], ["玄凤 收留", "玄凤 带回"], ["小鸡 收留", "鸟 领养 捡"],
]
QUERIES = [term for pair in PAIRS for term in pair] + REGULAR


def filters():
    return dict(keyword_groups=[dict(operator="all", terms=q.split()) for q in QUERIES],
                keyword_operator="any", published_within="7", sort="time_descending", content_type="0")


def require(valid, message):
    if not valid:
        raise ValueError(message)


async def snapshot(db, account_ids):
    results = {}
    mapping, cp = m.CrawlerTaskContentMap, m.CrawlerCheckpoint
    for label, query, expected in [
        ("attribution", select(mapping.id, mapping.content_id, mapping.account_id, mapping.shard_id, mapping.result_id)
         .join(XhsNote, XhsNote.note_id == mapping.content_id).join(m.CrawlerTaskShard, m.CrawlerTaskShard.shard_id == mapping.shard_id)
         .where(mapping.task_id == MAIN, mapping.account_id.in_(account_ids), mapping.result_id == XhsNote.id,
                m.CrawlerTaskShard.task_id == MAIN).order_by(mapping.id), 1707),
        ("details", select(cp.id, cp.shard_id, cp.scope, cp.payload_json, cp.version)
         .where(cp.task_id == MAIN, cp.boundary == "detail").order_by(cp.id), 1707),
        ("raw", select(RawResponse.response_id, RawResponse.body_sha256, RawResponse.shard_id, RawResponse.account_id)
         .where(RawResponse.task_id == MAIN).order_by(RawResponse.response_id), 1976),
    ]:
        rows = [list(row) for row in await db.execute(query)]
        require(len(rows) == expected, f"{label} 数量有变化，请重新核对")
        results[label] = dict(count=len(rows), sha256=hashlib.sha256(json.dumps(rows).encode()).hexdigest())
    return results


async def merge(repo, apply):
    async with repo.write() as db:
        tasks = {t.task_id: t for t in await db.scalars(select(m.CrawlerTask).where(m.CrawlerTask.task_id.in_(EXPECTED)))}
        require(set(tasks) == set(EXPECTED), "任务列表发生变化")
        task = tasks.pop(MAIN)
        if task.name == NAME and all(t.status == "archived" for t in tasks.values()):
            return {"status": "already_merged"}
        ids = json.loads(task.account_ids_json)
        require(len(ids) == 1 and len(set(QUERIES)) == 46, "主账号或关键词配置异常")
        for item in [task, *tasks.values()]:
            require((item.name, item.status, item.run_number, item.checkpoint_version, item.content_count,
                     item.config_fingerprint) == EXPECTED[item.task_id], "任务进度或配置已变化")
            require(item.platform == "xhs" and item.purpose == "crawl" and item.crawler_type == "search"
                    and item.request_budget in (None, 5000) and not item.requests_used and not item.comment_count
                    and not json.loads(item.risk_event_ids_json) and not item.next_run_at, "任务限制或数据有变化")
        for model in (m.CrawlerTaskContentMap, m.CrawlerTaskCommentMap, m.CrawlerCheckpoint, RawResponse):
            require(not await db.scalar(select(func.count()).select_from(model).where(model.task_id.in_(list(tasks)))),
                    "归档任务含有数据，请重新核对")
        require(not await db.scalar(select(m.CrawlerTaskShard.shard_id).where(
            m.CrawlerTaskShard.task_id.in_(EXPECTED), m.CrawlerTaskShard.lease_token.is_not(None)).limit(1)), "任务仍在执行")
        before = await snapshot(db, ids)
        shards = await repo.shards(db, MAIN)
        existing = {s.target: s for s in shards}
        require(len(shards) == len(existing) == 10 and set(existing).issubset(QUERIES), "原分片已变化")
        request = TaskCreateRequest(name=NAME, platform="xhs", account_ids=ids, login_type=task.login_type,
            filters=filters(), enable_comments=False, enable_sub_comments=False, enable_media=True, savings_mode="apply",
            authorization_until=task.authorization_until, recovery_policy=task.recovery_policy,
            proxy_pool_id=task.proxy_pool_id, save_option=task.save_option)
        cfg = TaskService(repo).configuration(request)
        require(search_queries(request.targets, request.filters) == QUERIES, "分组搜索结果不符合配置")
        if not apply:
            return dict(status="checked", **before)
        for index, target in enumerate(QUERIES):
            shard = existing.get(target)
            if not shard:
                shard = m.CrawlerTaskShard(shard_id=uid(), task_id=MAIN, target=target)
                shards.append(shard)
                db.add(shard)
            shard.target_index = index
        settings = {field: cfg[field] for field in ("start_page", "headless", "enable_media", "enable_comments",
            "enable_sub_comments", "request_interval", "comment_per_post", "savings_mode", "refresh_budget")}
        settings.update(rotation_pairs=PAIRS, rotation_index=0)
        task.storage_json = json.dumps(settings, ensure_ascii=False)
        task.filters_json = json.dumps(request.filters, ensure_ascii=False)
        task.targets_json = json.dumps(request.targets, ensure_ascii=False)
        task.name = NAME
        task.request_budget = task.total_quota = task.schedule_interval_minutes = None
        task.total_comment_quota = cfg["comment_limit"]
        task.config_fingerprint = hashlib.sha256(json.dumps(cfg, sort_keys=True).encode()).hexdigest()
        await repo.queue_new_run(db, task, shards)
        task.status = "paused"
        for s in shards:
            if s.status == "queued":
                s.status = "paused"
        for item in tasks.values():
            item.status = "archived"
            item.control_requested = ""
            item.schedule_interval_minutes = item.request_budget = None
            for shard in await repo.shards(db, item.task_id):
                shard.status = "archived"
            report(db, item, "已归档并合并至鹦鹉综合采集任务", "archive", details={"main": MAIN})
        report(db, task, "已合并鹦鹉任务，32 组常规词及 7 对轮换词，取消默认请求上限，等待手动启动", "merge",
               details={"archived": list(tasks), "preserved": before})
        await db.flush()
        require(await snapshot(db, ids) == before and sum(s.status == "paused" for s in shards) == 34,
                "合并后校验失败")
        return dict(status=task.status, active=34, archived=len(tasks), **before)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    repo = get_task_repository()
    try:
        print(json.dumps(await merge(repo, args.apply)))
    finally:
        await repo.close()


if __name__ == "__main__":
    asyncio.run(main())
