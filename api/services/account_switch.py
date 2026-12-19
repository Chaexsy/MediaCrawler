"""Switch an inactive task in place without rebuilding shards or result ownership."""
import hashlib
import json

from sqlalchemy import delete, select

from database import task_models as m
from .task_store import report, stored_counts, task_view, utcnow


async def switch_account(repo, task_id, request):
    request_hash = hashlib.sha256(request.model_dump_json().encode()).hexdigest()
    async with repo.write() as db:
        previous = await db.get(m.CrawlerAccountSwitch, (task_id, str(request.request_id)))
        if previous:
            if previous.request_hash != request_hash:
                raise ValueError("该请求编号已用于其他切换，请刷新后重试")
            return json.loads(previous.result_json)
        task = await db.get(m.CrawlerTask, task_id)
        if not task:
            raise KeyError(task_id)
        shards = await repo.shards(db, task_id)
        if task.status != "paused" or any(s.lease_token for s in shards):
            raise ValueError("请先暂停任务并等待全部 Worker 退出")
        if await db.scalar(select(m.CrawlerProxyLease.lease_id).where(
            m.CrawlerProxyLease.task_id == task_id, m.CrawlerProxyLease.released_at.is_(None)
        ).limit(1)):
            raise ValueError("代理租约尚未释放，请稍后重试")
        if (task.config_fingerprint != request.expected_fingerprint or
                task.checkpoint_version != request.expected_checkpoint_version):
            raise ValueError("任务配置或进度已变化，请刷新后重新选择账号")
        account = await db.get(m.CrawlerAccount, request.account_id)
        if not account or account.platform != task.platform:
            raise ValueError("账号不存在或平台不匹配")
        if account.risk_state != "clear":
            raise ValueError("新账号存在未处理的风险事件，请在账号中心确认")
        if account.cooldown_until and account.cooldown_until > utcnow():
            raise ValueError("新账号仍在限频等待期")
        from .source_control import members, task_block
        if reason := await task_block(db, task, account_ids=[account.account_id]):
            raise ValueError(reason)
        if await db.scalar(select(m.CrawlerTaskShard.shard_id).where(
            m.CrawlerTaskShard.account_id.in_(await members(db, account)),
            m.CrawlerTaskShard.lease_token.is_not(None)
        ).limit(1)):
            raise ValueError("新账号正在使用中，请等待其任务退出")
        before = [{key: getattr(s, key) for key in (
            "shard_id", "target_index", "status", "current_page", "current_offset", "account_id"
        )} for s in shards]
        old_accounts = json.loads(task.account_ids_json)
        if old_accounts == [account.account_id]:
            raise ValueError("请选择与当前任务不同的账号")
        start_page = json.loads(task.storage_json)["start_page"]
        unfinished = [s for s in shards if s.status not in ("completed", "skipped")]
        await db.execute(delete(m.CrawlerCheckpoint).where(
            m.CrawlerCheckpoint.shard_id.in_([s.shard_id for s in unfinished]),
            m.CrawlerCheckpoint.boundary.not_in(("detail", "verification", "comments", "replies", "account_switch")),
        ))
        # The incident remains auditable, but its closed browser cannot be reused by a new account.
        markers = await db.scalars(select(m.CrawlerCheckpoint).where(
            m.CrawlerCheckpoint.shard_id.in_([s.shard_id for s in unfinished]),
            m.CrawlerCheckpoint.boundary.in_(("verification", "comments", "replies")),
        ))
        for marker in markers:
            state = json.loads(marker.payload_json)
            if marker.boundary != "verification":
                if state.get("done"):
                    marker.payload_json = json.dumps({"done": True})
                else:
                    await db.delete(marker)
                continue
            state.update(phase="closed", requested=False, message="账号已切换，原验证会话已关闭")
            marker.payload_json = json.dumps(state, ensure_ascii=False)
        for shard in unfinished:
            shard.account_id, shard.status = account.account_id, "paused"
            shard.current_page, shard.current_offset = start_page, 0
            shard.current_cursor = shard.current_since_id = shard.current_search_id = None
            shard.last_error = shard.next_run_at = None
        # Every future round must also discard target metadata tied to the old account.
        from database.task_mapping import scope_key
        await db.execute(delete(m.CrawlerCheckpoint).where(
            m.CrawlerCheckpoint.task_id == task_id, m.CrawlerCheckpoint.boundary == "account_switch",
        ))
        for shard in shards:
            db.add(m.CrawlerCheckpoint(task_id=task_id, shard_id=shard.shard_id,
                boundary="account_switch", scope=scope_key("account_switch", ""),
                payload_json=json.dumps({"account_id": account.account_id, "refresh_target_session": True})))
        task.account_ids_json = json.dumps([account.account_id])
        task.login_type = account.login_type
        task.control_requested, task.status = "pause", "paused"
        task.current_account_id = account.account_id
        task.current_page, task.current_offset = start_page, 0
        task.current_cursor = task.current_since_id = task.current_search_id = None
        task.current_worker_id = task.current_proxy_lease_id = task.heartbeat_at = None
        task.next_run_at = None
        task.checkpoint_version += 1
        task.config_fingerprint = hashlib.sha256((task.config_fingerprint + request_hash).encode()).hexdigest()
        report(db, task, f"已切换账号，{len(unfinished)} 个未完成分片将从第 {start_page} 页重扫，任务保持暂停", "account_switch",
               details={"request_id": str(request.request_id), "previous_accounts": old_accounts,
                        "account_id": account.account_id, "shards_before": before})
        result = (await stored_counts(db, [task_view(task, shards)]))[0]
        db.add(m.CrawlerAccountSwitch(task_id=task_id, request_id=str(request.request_id),
                                     request_hash=request_hash, result_json=json.dumps(result)))
        return result
