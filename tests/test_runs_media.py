"""Offline acceptance of run boundaries, rotating searches and private still images."""
import asyncio
from datetime import timedelta
import hashlib
import io
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
from minio.error import S3Error
from PIL import Image
import pytest
from sqlalchemy import select

import config
from api.main import app
from api.services import collection_diagnostics, media_store, task_results, task_store
from api.services.task_store import select_rotation
from database import task_mapping as ctx, task_models as m
from deploy.ecs.merge_parrot import PAIRS, QUERIES, REGULAR, filters
from media_downloader import MediaDownloader, still_images
from media_platform.xhs.core import XiaoHongShuCrawler
from tests.test_source_budgets import permission, queue, start
from tests.test_task_queue import draft
from tools.request_guard import RequestGuard


@pytest.mark.asyncio
async def test_unlimited_round_cross_day_restart_and_history(queue, monkeypatch):
    tid, claim = await start(queue, monkeypatch, targets=["线索"])
    monkeypatch.setattr("tools.request_guard.interruptible_wait", AsyncMock())
    guard = RequestGuard()
    await guard.before_request("xhs", "search")
    async with queue.write() as db:
        task = await db.get(m.CrawlerTask, tid)
        assert task.request_budget is None
        task.requests_used = 4999
        usage = await db.get(m.CrawlerRequestUsage, guard.usage)
        usage.attempts = 4999
        source = await db.get(m.CrawlerSource, usage.source_id)
        source.daily_budget, source.used = 10000, 4999
    await queue.finish(claim["lease_token"], "paused")
    second = task_store.TaskRepository(queue.engine)
    monkeypatch.setattr(task_store, "_repo", second)
    await second.action(tid, "resume")
    resumed = await second.claim_shard("replacement")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", resumed["lease_token"])
    monkeypatch.setattr("tools.request_guard.utcnow", lambda: task_store.utcnow() + timedelta(days=1))
    await asyncio.gather(*(RequestGuard().before_request("xhs", purpose) for purpose in ("detail", "detail", "search")))
    assert await ctx.save("xhs", {"note_id": "1", "desc": "捡到一只小鸟"})
    assert not await ctx.save("xhs", {"note_id": "1", "desc": "重复线索"})
    assert (await queue.get_task(tid))["requests_used"] == 5002
    await second.finish(resumed["lease_token"], "completed")
    await second.action(tid, "run")
    assert (await collection_diagnostics.usage_history(queue, tid))["total"] == 1
    await second.claim_shard("next")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture") as api:
        url = f"/api/tasks/{tid}/usage"
        latest, prior = (await api.get(url + "/history")).json()["items"]
        assert latest["run_number"] == 2 and latest["requests_used"] == 0 and latest["requests_per_content"] is None
        assert prior["finished_at"] and prior["new_content_count"] == 1 and prior["requests_per_content"] == 5002
        detail = (await api.get(url, params={"run_number": 1})).json()
        assert sum(item["attempts"] for item in detail["items"]) == prior["requests_used"] == 5002
        assert (await api.get(url + "/history?limit=1&offset=1")).json()["items"] == [prior]


@pytest.mark.asyncio
async def test_seven_pairs_before_regular_resume_and_wrap(queue):
    from api.services import source_control
    task = await draft(queue, filters=filters())
    tid = task["task_id"]
    assert len(REGULAR) == 32 and len(set(QUERIES)) == 46
    assert [s["target"] for s in task["shards"]] == QUERIES
    await source_control.save_source(queue, permission(task["account_ids"]))
    async with queue.write() as db:
        row = await db.get(m.CrawlerTask, tid)
        row.storage_json = json.dumps(dict(task["storage"], rotation_pairs=PAIRS, rotation_index=0))
        select_rotation(row, await queue.shards(db, tid))
    for index, pair in enumerate([*PAIRS, PAIRS[0]]):
        state = await queue.action(tid, "run" if index else "start")
        assert [s["target"] for s in state["shards"] if s["status"] == "queued"] == pair + REGULAR
        for query in pair + REGULAR[:1]:
            job = await queue.claim_shard("worker")
            assert job["target"] == query
            await queue.finish(job["lease_token"], "completed")
            if query == pair[0]:
                await queue.action(tid, "pause")
                await queue.action(tid, "resume")
        await queue.action(tid, "pause")


@pytest.mark.asyncio
async def test_rotation_search_stops_at_first_page(queue, monkeypatch):
    from tests.test_lead_lifecycle import page_replay
    await start(queue, monkeypatch)
    crawler = page_replay(monkeypatch, ["1"])
    monkeypatch.setattr(config, "XHS_FIRST_PAGE_ONLY", True, raising=False)
    crawler.xhs_client.get_note_by_keyword.return_value = {"items": [{"id": "1"}], "has_more": True}
    await XiaoHongShuCrawler.search(crawler)
    assert crawler.xhs_client.get_note_by_keyword.await_count == 1
    assert (await ctx.progress("search"))["done"]


class Bucket:
    def __init__(self):
        self.data = {}
        self.puts = []

    def put_object(self, bucket, key, stream, length, **kwargs):
        assert bucket == "birdie-media" and kwargs["content_type"] == "image/png"
        self.puts.append(key)
        self.data[key] = stream.read()
        assert length == len(self.data[key])

    def stat_object(self, bucket, key):
        if key not in self.data:
            raise S3Error("NoSuchKey", "missing", key, "test", "test", None)
        data = self.data[key]
        return SimpleNamespace(size=len(data), etag=hashlib.md5(data).hexdigest(),
            metadata={"x-amz-meta-sha256": hashlib.sha256(data).hexdigest()})

    def get_object(self, bucket, key):
        stream = io.BytesIO(self.data[key])
        stream.headers = self.stat_object(bucket, key).metadata
        stream.release_conn = lambda: None
        return stream


def png(color):
    stream = io.BytesIO()
    Image.new("RGB", (4, 4), color).save(stream, "PNG")
    return stream.getvalue()


@pytest.mark.asyncio
@pytest.mark.parametrize("platform,host", [("xhs", "img.xhscdn.com"), ("dy", "p.douyinpic.com"), ("wb", "wx1.sinaimg.cn")])
async def test_only_new_stills_previews_and_exports(queue, monkeypatch, platform, host):
    tid, claim = await start(queue, monkeypatch, platform=platform, targets=["线索"], enable_media=True)
    monkeypatch.setattr("tools.request_guard.interruptible_wait", AsyncMock())
    monkeypatch.setenv("CRAWLER_MEDIA_MIN_FREE_GIB", "0")
    images_by_path = {path: png(color) for path, color in (
        ("/1", "gray"), ("/2", "black"), ("/frame", "white"), ("/cover", "blue"))}
    sent = []

    def send(request):
        sent.append(request.url.path)
        return httpx.Response(200, headers={"content-type": "image/png"}, content=images_by_path[request.url.path])

    monkeypatch.setattr(still_images, "make_async_client", lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(send)))
    bucket = Bucket()
    monkeypatch.setattr(media_store, "client", lambda: bucket)
    downloader = MediaDownloader(platform, request_guard=RequestGuard())
    base = f"https://{host}/"
    pic = {"url_original": base + "1", "url": base + "small", "live_photo": True, "video": {"url": base + "live.mp4"}}
    album = {{"xhs": "image_list", "dy": "images", "wb": "pics"}[platform]: [pic, {"url": base + "2"}]}
    video = {"type": "video", "first_frame_url": base + "frame", "cover": base + "cover", "page_pic": base + "cover",
             "media_info": {"stream_url": base + "file.mp4"}, "play_addr": {"url_list": [base + "other.mp4"]}}
    movie = {"type": "video", "page_info" if platform == "wb" else "video": video}
    model, _, field = ctx.TABLES[platform]
    for identity, raw in [("1", album), ("2", movie), ("3", movie)]:
        if identity == "3":
            video["first_frame_url"] = base + "play.mp4"
        assert await ctx.save(platform, {field: identity, "_media_raw": raw})
        if identity == "1":
            monkeypatch.setenv("CRAWLER_MEDIA_MIN_FREE_GIB", "9999999")
            with pytest.raises(ctx.BoundaryExit, match="media_disk"):
                await media_store.drain(lambda: downloader)
            assert not sent
            monkeypatch.setenv("CRAWLER_MEDIA_MIN_FREE_GIB", "0")
            original = media_store.save_progress

            async def crash(*args, **kwargs):
                if kwargs.get("commit_image"):
                    raise ctx.BoundaryExit("lost")
                return await original(*args, **kwargs)

            with monkeypatch.context() as interrupted:
                interrupted.setattr(media_store, "save_progress", crash)
                with pytest.raises(ctx.BoundaryExit, match="lost"):
                    await media_store.drain(lambda: downloader)
        await media_store.drain(lambda: downloader)
    await queue.finish(claim["lease_token"], "completed")
    await queue.action(tid, "run")
    next_job = await queue.claim_shard("second")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", next_job["lease_token"])
    assert not await ctx.save(platform, {field: "1", "_media_raw": album})
    await media_store.drain(lambda: downloader)
    assert sent == ["/1", "/2", "/frame", "/cover"]
    assert len(bucket.data) == 4 and all(k.startswith(f"media/crawler-{platform}/") for k in bucket.data)
    assert (await collection_diagnostics.task_usage(queue, tid, 1))["requests_used"] == 4
    async with queue.sessions() as db:
        assert not await db.scalar(select(m.CrawlerMediaJob))
        assert (await db.get(model, 2)).video_preview_source == "first_frame"
        assert (await db.get(model, 3)).video_preview_source == "cover"
    query, fields = task_results.statement(platform, "content", tid)
    rows = json.loads(b"".join([data async for data in task_results.export(queue, query, fields, "json")]))
    assert sum(len(r["image_object_keys"]) for r in rows) == 2
    assert all(r["media_status"] == "ready" for r in rows)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture") as api:
        path = f"/api/data/records/{platform}/1/images"
        images = (await api.get(path)).json()["images"]
        assert len(images) == 2 and images[0]["source"] == "minio"
        assert (await api.get(images[1]["url"])).content == images_by_path["/2"]
        assert (await api.get(path + "/2")).status_code == 404


@pytest.mark.asyncio
@pytest.mark.parametrize("platform,host", [("xhs", "img.xhscdn.com"), ("dy", "p.douyinpic.com"), ("wb", "wx1.sinaimg.cn")])
async def test_reuse_identical_image_bytes_across_albums_previews_and_runs(queue, monkeypatch, platform, host):
    tid, claim = await start(queue, monkeypatch, platform=platform, targets=["寻主"], enable_media=True)
    monkeypatch.setenv("CRAWLER_MEDIA_MIN_FREE_GIB", "0")
    bucket = Bucket()
    monkeypatch.setattr(media_store, "client", lambda: bucket)
    original, different = png((128, 128, 128)), png((128, 128, 129))
    paths = []

    def send(request):
        paths.append(request.url.path)
        data = different if request.url.path == "/other" else original
        return httpx.Response(200, headers={"content-type": "image/png"}, content=data)

    monkeypatch.setattr(still_images, "make_async_client", lambda **kw: httpx.AsyncClient(transport=httpx.MockTransport(send)))
    downloader = MediaDownloader(platform, request_guard=RequestGuard())
    model, _, field = ctx.TABLES[platform]
    base = f"https://{host}/"
    album_field = {"xhs": "image_list", "dy": "images", "wb": "pics"}[platform]
    album = {album_field: [{"url": base + path} for path in ("a", "a", "alias", "other")]}
    assert await ctx.save(platform, {field: "1", "_media_raw": album})
    await media_store.drain(lambda: downloader)
    assert paths == ["/a", "/alias", "/other"] and len(bucket.puts) == 2
    common_key, distinct_key = bucket.puts
    await queue.finish(claim["lease_token"], "completed")
    await queue.action(tid, "run")
    lease = await queue.claim_shard("next")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", lease["lease_token"])
    film = {"type": "video", "page_info" if platform == "wb" else "video": {"type": "video", "cover": base + "cover"}}
    assert await ctx.save(platform, {field: "2", "_media_raw": film})
    assert await ctx.save(platform, {field: "3", "_media_raw": {album_field: [{"url": base + "copy"}]}})
    await media_store.drain(lambda: downloader)
    assert paths[-2:] == ["/cover", "/copy"] and len(bucket.puts) == 2
    async with queue.sessions() as db:
        assert media_store.object_keys(await db.get(model, 1)) == [common_key, distinct_key]
        film_row = await db.get(model, 2)
        assert (film_row.video_preview_key, film_row.video_preview_source) == (common_key, "cover")
        assert media_store.object_keys(await db.get(model, 3)) == [common_key]
        assert (await db.get(m.CrawlerMediaObject, (platform, hashlib.sha256(original).hexdigest()))).writer_lease is None
    # A missing shared object must be repaired at the same destination for every existing reference.
    del bucket.data[common_key]
    assert await ctx.save(platform, {field: "4", "_media_raw": {album_field: [{"url": base + "repair"}]}})
    await media_store.drain(lambda: downloader)
    assert bucket.puts == [common_key, distinct_key, common_key]
    assert media_store.read_image(platform, common_key) == (original, "image/png")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://fixture") as api:
        for row_id in range(1, 5):
            assert (await api.get(f"/api/data/records/{platform}/{row_id}/images/0")).content == original


@pytest.mark.asyncio
async def test_upload_outage_retries_saved_job_without_duplicate_objects(queue, monkeypatch):
    await start(queue, monkeypatch, targets=['寻鸟'], enable_media=True)
    monkeypatch.setenv('CRAWLER_MEDIA_MIN_FREE_GIB', '0')
    bucket = Bucket()
    monkeypatch.setattr(media_store, 'client', lambda: bucket)
    monkeypatch.setattr(media_store, 'fetch_image', AsyncMock(return_value=('image', png('red'), 'png')))
    monkeypatch.setattr(media_store, 'asyncio', SimpleNamespace(sleep=AsyncMock(), to_thread=asyncio.to_thread))
    real_upload = media_store.upload
    attempts = []

    def upload(receipt, data):
        attempts.append(receipt['key'])
        if len(attempts) <= 3:
            raise OSError('temporary storage outage')
        real_upload(receipt, data)

    monkeypatch.setattr(media_store, 'upload', upload)
    raw = {'image_list': [{'url': 'https://img.xhscdn.com/test'}]}
    assert await ctx.save('xhs', {'note_id': 'retry', '_media_raw': raw})
    await media_store.drain(lambda: None)
    assert len(attempts) == 4 and len(set(attempts)) == 1 and bucket.puts == [attempts[0]]
    async with queue.sessions() as db:
        assert (await db.scalar(select(ctx.TABLES['xhs'][0]))).media_status == 'ready'
        assert await db.scalar(select(m.CrawlerMediaJob)) is None


@pytest.mark.asyncio
async def test_changed_bytes_after_interruption_cannot_replace_a_shared_object(queue, monkeypatch):
    tid, claim = await start(queue, monkeypatch, targets=["寻主"], enable_media=True)
    monkeypatch.setenv("CRAWLER_MEDIA_MIN_FREE_GIB", "0")
    bucket = Bucket()
    monkeypatch.setattr(media_store, "client", lambda: bucket)
    first, replacement = png("red"), png("blue")
    images = [("image", data, "png") for data in (first, first, replacement, first)]
    monkeypatch.setattr(media_store, "fetch_image", AsyncMock(side_effect=images))
    raw = {"image_list": [{"url": "https://img.xhscdn.com/test"}]}
    assert await ctx.save("xhs", {"note_id": "one", "_media_raw": raw})
    await media_store.drain(lambda: None)
    original_key, = bucket.puts
    del bucket.data[original_key]
    assert await ctx.save("xhs", {"note_id": "two", "_media_raw": raw})
    with monkeypatch.context() as interrupted:
        interrupted.setattr(ctx, "boundary", AsyncMock(side_effect=ctx.BoundaryExit("controlled")))
        with pytest.raises(ctx.BoundaryExit, match="controlled"):
            await media_store.drain(lambda: None)
    await queue.finish(claim["lease_token"], "paused")
    await queue.action(tid, "resume")
    new_claim = await queue.claim_shard("resumed")
    monkeypatch.setenv("MEDIACRAWLER_LEASE", new_claim["lease_token"])
    await media_store.drain(lambda: None)
    assert bucket.puts[1] != original_key and bucket.data[bucket.puts[1]] == replacement
    assert await ctx.save("xhs", {"note_id": "three", "_media_raw": raw})
    await media_store.drain(lambda: None)
    assert bucket.puts[2] == original_key and bucket.data[original_key] == first
