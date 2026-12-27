"""Durable, shard-owned still-image uploads to the private Birdie bucket."""
import asyncio
from datetime import datetime
from functools import lru_cache
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import time
from uuid import uuid4

import httpx
from minio import Minio
from minio.error import S3Error, MinioException
from sqlalchemy import select
from urllib3 import PoolManager, Timeout
from urllib3.exceptions import HTTPError

from config.task_filters import LOCAL_TIME
from database import lead_state, task_mapping as ctx, task_models as m
from media_downloader.still_images import MAX_BYTES, fetch_image, image_plan
from .secrets import decrypt_secret, encrypt_secret
from .task_store import report, utcnow

BUCKET = "birdie-media"
MIME = {"jpg": "image/jpeg", "png": "image/png", "webp": "image/webp", "gif": "image/gif", "avif": "image/avif"}
STORAGE_ERRORS = (MinioException, HTTPError, OSError, ValueError, KeyError)


@lru_cache(maxsize=1)
def client():
    return Minio(os.getenv("CRAWLER_MINIO_ENDPOINT", "minio:9000"),
                 access_key=os.environ["CRAWLER_MINIO_ACCESS_KEY"], secret_key=os.environ["CRAWLER_MINIO_SECRET_KEY"],
                 secure=os.getenv("CRAWLER_MINIO_TLS", "false").lower() == "true", region="us-east-1",
                 http_client=PoolManager(timeout=Timeout(connect=3, read=25), retries=False))


def min_free_gib():
    return float(os.getenv("CRAWLER_MEDIA_MIN_FREE_GIB", "6"))


def free_space_gib():
    staging = os.getenv("CRAWLER_MEDIA_STAGING_DIR")
    directory = Path(staging) if staging else Path("data")
    if staging:
        # A missing bind mount must never redirect uploads to the container layer.
        if not directory.is_dir() or directory.stat().st_dev == Path.cwd().stat().st_dev:
            raise OSError("媒体中转盘未挂载")
    elif not directory.exists():
        directory = Path.cwd()
    return shutil.disk_usage(directory).free / 2**30


def has_space(required_bytes=0):
    try:
        return free_space_gib() >= min_free_gib() + required_bytes / 2**30
    except OSError:
        return False


def check_space():
    if not has_space():
        raise ctx.BoundaryExit("media_disk")


def disk_warning():
    try:
        available = f"剩余 {free_space_gib():.2f} GiB"
    except OSError:
        available = "剩余空间读取失败"
    return f"媒体中转盘空间不足或不可用，{available}，暂停阈值 {min_free_gib():g} GiB"


def disk_status():
    minimum = min_free_gib()
    media_warning = max(minimum, float(os.getenv('CRAWLER_MEDIA_WARN_GIB', '12')))
    system_warning = float(os.getenv('CRAWLER_SYSTEM_WARN_GIB', '8'))
    warnings = {}
    try:
        media = free_space_gib()
    except OSError:
        media = None
        warnings['unavailable'] = '媒体中转盘不可用，请检查数据盘挂载'
    else:
        if media < minimum:
            warnings['blocked'] = f'媒体中转盘剩余 {media:.2f} GiB，低于 {minimum:g} GiB，暂停新文件上传'
        elif media < media_warning:
            warnings['media'] = f'媒体中转盘剩余 {media:.2f} GiB，低于预警值 {media_warning:g} GiB'
    system = shutil.disk_usage('/').free / 2**30
    if system < system_warning:
        warnings['system'] = f'系统盘剩余 {system:.2f} GiB，低于预警值 {system_warning:g} GiB'
    return dict(system_free_gib=round(system, 2), media_free_gib=round(media, 2) if media is not None else None,
                system_warn_gib=system_warning, media_warn_gib=media_warning, min_free_gib=minimum,
                warnings=warnings)


def object_keys(row):
    keys = json.loads(getattr(row, "image_object_keys", None) or "[]")
    if getattr(row, 'video_preview_key', None) and row.video_preview_key not in keys:
        keys.insert(0, row.video_preview_key)
    return keys


def read_image(platform, key):
    if not re.fullmatch(rf"media/crawler-{re.escape(platform)}/\d{{4}}/\d{{2}}/[a-f0-9]{{32}}\.(jpg|webp|png|gif|avif)", key):
        raise KeyError("图片不存在")
    response = client().get_object(BUCKET, key)
    try:
        data = response.read(MAX_BYTES + 1)
        if len(data) > MAX_BYTES or hashlib.sha256(data).hexdigest() != response.headers.get("x-amz-meta-sha256"):
            raise OSError("图片校验失败")
        return data, MIME[key.rsplit(".", 1)[1]]
    finally:
        response.close()
        response.release_conn()


def uploaded(receipt):
    try:
        obj = client().stat_object(BUCKET, receipt["key"])
    except S3Error as exc:
        # A missing object may return 403 when the writer has no ListBucket permission.
        if exc.code in ("NoSuchKey", "NoSuchObject", "NotFound", "AccessDenied"):
            return False
        raise
    return (obj.size == receipt["size"] and obj.etag == receipt["md5"]
            and obj.metadata.get("x-amz-meta-sha256") == receipt["sha256"])


def upload(receipt, data):
    # Single PUT gives a content MD5 ETag even for images larger than the SDK's default part.
    key = receipt["key"]
    client().put_object(BUCKET, key, io.BytesIO(data), length=len(data), part_size=MAX_BYTES,
                        content_type=MIME[key.rsplit(".", 1)[1]], metadata={"sha256": receipt["sha256"]})
    if not uploaded(receipt):
        raise OSError("MinIO 上传校验失败")


def encode(plan):
    return encrypt_secret(json.dumps(plan, separators=(",", ":")))


def enqueue(db, task, shard, source, row, raw):
    options = image_plan(task.platform, raw)
    row.media_updated_at = int(time.time() * 1000)
    row.image_object_keys = row.image_object_keys or '[]'
    if not any(options):
        if not object_keys(row):
            row.media_status = "missing" if options else "none"
        return
    prefix = datetime.now(LOCAL_TIME).strftime(f"media/crawler-{task.platform}/%Y/%m/")
    remaining = []
    for group in options:
        if group and group not in remaining:
            remaining.append(group)
    plan = dict(prefix=prefix, remaining=remaining, missing=not all(options))
    row.media_status = "pending"
    db.add(m.CrawlerMediaJob(task_id=task.task_id, shard_id=shard.shard_id, platform=task.platform,
        result_id=row.id, source_id=source.source_id, grant_version=source.version, manifest=encode(plan)))


def can_store_media(row):
    return row is not None and not row.withdrawn and row.lead_status in (*lead_state.OPEN_STATES, 'resolved')


async def owned_job(db, task, shard, key):
    job = await db.get(m.CrawlerMediaJob, key)
    if not job or (job.task_id, job.shard_id) != (task.task_id, shard.shard_id):
        raise ctx.BoundaryExit("lost")
    row = await db.get(ctx.TABLES[task.platform][0], job.result_id)
    return job, row


async def reserve_destination(key, plan):
    """Persist a single destination and its job receipt before any PUT, including across workers."""
    receipt = plan["receipt"]
    while True:
        async with ctx.ownership() as (db, task, shard):
            job, row = await owned_job(db, task, shard, key)
            if not can_store_media(row):
                await db.delete(job)
                return False
            obj = await db.get(m.CrawlerMediaObject, (job.platform, receipt["sha256"]))
            if obj is None:
                obj = m.CrawlerMediaObject(platform=job.platform, sha256=receipt["sha256"], object_key=receipt["key"])
                db.add(obj)
            busy = False
            if obj.writer_lease and obj.writer_lease != shard.lease_token:
                busy = await db.scalar(select(m.CrawlerTaskShard.shard_id).where(
                    m.CrawlerTaskShard.lease_token == obj.writer_lease))
                if not busy:
                    busy = await db.scalar(select(m.WorkbuddyRun.batch).where(
                        m.WorkbuddyRun.lease == obj.writer_lease, m.WorkbuddyRun.lease_until > utcnow()))
            if not busy:
                obj.writer_lease = shard.lease_token
                receipt["key"] = obj.object_key
                job.manifest = encode(plan)
                row.media_status = "pending"
                row.media_updated_at = int(time.time() * 1000)
                shard.last_progress_at = utcnow()
                return True
        # Release the queue lock while the other shard uploads or loses its lease.
        await asyncio.sleep(0.5)


async def save_progress(key, plan, *, commit_image=False, failure=False):
    async with ctx.ownership() as (db, task, shard):
        job, row = await owned_job(db, task, shard, key)
        receipt = plan.get("receipt")
        if receipt:
            obj = await db.get(m.CrawlerMediaObject, (job.platform, receipt["sha256"]))
            if obj and obj.writer_lease == shard.lease_token:
                obj.writer_lease = None
            elif not obj and commit_image:
                # A receipt written by the pre-index worker can already have a verified object.
                db.add(m.CrawlerMediaObject(platform=job.platform, sha256=receipt["sha256"], object_key=receipt["key"]))
        if not can_store_media(row):
            await db.delete(job)
            return False
        if commit_image:
            if receipt["role"] == "image":
                keys = json.loads(row.image_object_keys or '[]')
                if receipt["key"] not in keys:
                    row.image_object_keys = json.dumps([*keys, receipt["key"]])
            elif not row.video_preview_key or receipt['role'] == 'first_frame':
                row.video_preview_key = receipt["key"]
                row.video_preview_source = receipt["role"]
            plan.pop("receipt")
            plan["remaining"].pop(0)
        row.media_updated_at = int(time.time() * 1000)
        shard.last_progress_at = utcnow()
        if plan["remaining"]:
            row.media_status = "failed" if failure else "pending"
            job.manifest = encode(plan)
        else:
            row.media_status = "ready"
            if plan["missing"]:
                row.media_status = "partial" if object_keys(row) else "missing"
                report(db, task, f"内容记录 {row.id} 缺少可用静态图片", "media", "warning", shard.shard_id)
            await db.delete(job)
        return True


async def transfer(downloader, key, plan):
    # Persist the destination before PUT. A restart after PUT can finish without re-fetching the image.
    previous = plan.get("receipt")
    if previous and await asyncio.to_thread(uploaded, previous):
        await save_progress(key, plan, commit_image=True)
        return
    image = await fetch_image(downloader, plan["remaining"][0])
    if not image:
        plan["missing"] = True
        plan["remaining"].pop(0)
        plan.pop("receipt", None)
        await save_progress(key, plan)
        return
    role, data, suffix = image
    digest = hashlib.sha256(data).hexdigest()
    # An expired URL can serve different bytes on a retry. Never overwrite a shared object with them.
    if previous and previous["sha256"] == digest:
        destination = previous["key"]
    else:
        destination = plan["prefix"] + uuid4().hex + "." + suffix
    receipt = dict(key=destination, role=role, size=len(data), sha256=digest,
                   md5=hashlib.md5(data, usedforsecurity=False).hexdigest())
    plan["receipt"] = receipt
    if not await reserve_destination(key, plan):
        return
    for attempt in range(3):
        await ctx.boundary()
        check_space()
        try:
            if (previous or receipt["key"] != destination or attempt) and await asyncio.to_thread(uploaded, receipt):
                break
            await asyncio.to_thread(upload, receipt, data)
            break
        except STORAGE_ERRORS:
            if attempt == 2:
                raise
            await asyncio.sleep(2 ** attempt)
    await save_progress(key, plan, commit_image=True)


async def drain(get_downloader):
    """Run on login and after every admission. Do not hold the queue lock over network I/O."""
    retries = 0
    while True:
        async with ctx.ownership() as (db, task, shard):
            job = await db.scalar(select(m.CrawlerMediaJob).where(
                m.CrawlerMediaJob.task_id == task.task_id, m.CrawlerMediaJob.shard_id == shard.shard_id
            ).order_by(m.CrawlerMediaJob.result_id).limit(1))
            if not job:
                return
            source = await lead_state.grant(db, task, shard, operation="media")
            row = await db.get(ctx.TABLES[task.platform][0], job.result_id)
            if not can_store_media(row):
                await db.delete(job)
                continue
            if (source.source_id, source.version) != (job.source_id, job.grant_version):
                row.media_status = "expired"
                row.media_updated_at = int(time.time() * 1000)
                await db.delete(job)
                report(db, task, "账号权限已变化，原图片地址已失效", "media", "warning", shard.shard_id)
                continue
            key = (task.platform, job.result_id)
            plan = json.loads(decrypt_secret(job.manifest))
        check_space()
        try:
            client()
            await transfer(get_downloader(), key, plan)
            retries = 0
        except httpx.RequestError:
            await save_progress(key, plan, failure=True)
            raise ctx.BoundaryExit("media_fetch") from None
        except STORAGE_ERRORS:
            await save_progress(key, plan, failure=True)
            if retries >= 2:
                raise ctx.BoundaryExit("media_storage") from None
            # Reload the saved receipt and check ownership again before retrying.
            retries += 1
            await asyncio.sleep(5 * retries)
