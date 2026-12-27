"""Transfer only missing content, checkpointing full video files on the private volume."""
import asyncio
import base64
from datetime import datetime
import hashlib
import json
import mimetypes
import os
from pathlib import Path
import re
import time
from uuid import uuid4

from minio.error import S3Error
from sqlalchemy import select

from config.task_filters import LOCAL_TIME
from database import task_models as m
from database.task_mapping import TABLES
from workbuddy_pc.scanner import IMAGES, VIDEOS, CHUNK
from . import media_store
from .workbuddy_sync import transaction, increment, Interrupted

STAGING = Path(os.getenv('CRAWLER_MEDIA_STAGING_DIR', '/app/incoming'))


class MediaUnavailable(Exception):
    """A file-specific failure that must not interrupt subsequent transfers."""


def set_status(row, status):
    row.media_status = status
    row.media_updated_at = max(int(time.time() * 1000), (row.media_updated_at or 0) + 1)


def present(key, digest, size):
    try:
        info = media_store.client().stat_object(media_store.BUCKET, key)
    except S3Error as exc:
        if exc.code in ('NoSuchKey', 'NoSuchObject', 'NotFound', 'AccessDenied'):
            return False
        raise
    return info.size == size and info.metadata.get('x-amz-meta-sha256') == digest


def put(path, key, digest, size):
    with path.open('rb') as fp:
        if hashlib.file_digest(fp, 'sha256').hexdigest() != digest:
            raise ValueError('本地文件已变化')
        fp.seek(0)
        media_store.client().put_object(media_store.BUCKET, key, fp, length=size,
            content_type=mimetypes.guess_type(key)[0] or 'application/octet-stream',
            part_size=media_store.MAX_BYTES if Path(key).suffix in IMAGES else 0,
            metadata={'sha256': digest}, num_parallel_uploads=1)
    if not present(key, digest, size):
        raise OSError('MinIO 对象校验失败')


async def send(repo, run, client, key, digest, size):
    path = STAGING / (digest + '.part')
    if await asyncio.to_thread(present, key, digest, size):
        path.unlink(missing_ok=True)
        return False
    if path.exists() and path.stat().st_size > size:
        path.unlink()
    # The staged copy and the new MinIO object coexist on the data disk.
    remaining = size - (path.stat().st_size if path.exists() else 0)
    if not media_store.has_space(remaining + size):
        raise MediaUnavailable(media_store.disk_warning())
    with path.open('ab') as output:
        while output.tell() < size:
            if output.tell() and not media_store.has_space(2 * size - output.tell()):
                raise MediaUnavailable(media_store.disk_warning())
            data = await client.call('chunk', batch=run.batch, sha256=digest, offset=output.tell())
            if data is None:
                raise MediaUnavailable('本地媒体已移动或暂时不可读')
            chunk = base64.b64decode(data, validate=True)
            if not chunk or len(chunk) > min(CHUNK, size - output.tell()):
                raise MediaUnavailable('本地媒体长度已变化')
            output.write(chunk)
            if size > CHUNK:
                async with transaction(repo, run.batch, run.lease):
                    pass
    for attempt in range(3):
        try:
            # Multipart video PUTs can outlive a lease. Never retry while another thread is writing.
            upload = asyncio.create_task(asyncio.to_thread(put, path, key, digest, size))
            try:
                while not upload.done():
                    _, pending = await asyncio.wait({upload}, timeout=25)
                    if pending:
                        async with transaction(repo, run.batch, run.lease):
                            pass
            finally:
                await upload
            break
        except ValueError as error:
            path.unlink(missing_ok=True)
            raise MediaUnavailable('本地媒体内容发生变化或格式有误') from error
        except media_store.STORAGE_ERRORS:
            if attempt == 2:
                raise
            await asyncio.sleep(2 ** attempt)
            if await asyncio.to_thread(present, key, digest, size):
                break
            async with transaction(repo, run.batch, run.lease):
                pass
    path.unlink(missing_ok=True)
    return True


async def transfer(repo, run, client, job, media):
    digest, size, role = media['sha256'], media['size'], media['role']
    suffix = '.' + media['ext']
    if (not re.fullmatch('[a-f0-9]{64}', digest) or size <= 0 or role not in ('video', 'image', 'frame', 'cover')
            or suffix not in (VIDEOS if role == 'video' else IMAGES)):
        raise ValueError('媒体元信息无效')
    platform = job.platform
    link_key = (platform, job.result_id, digest, role)
    model = TABLES[platform][0]
    while True:
        async with transaction(repo, run.batch, run.lease) as (db, current):
            row = await db.get(model, job.result_id)
            if not row or row.withdrawn:
                return
            link = await db.get(m.WorkbuddyMedia, link_key)
            if link and link.ready:
                return
            obj = await db.get(m.CrawlerMediaObject, (platform, digest))
            if not obj:
                key = datetime.now(LOCAL_TIME).strftime(f'media/crawler-{platform}/%Y/%m/') + uuid4().hex + suffix
                obj = m.CrawlerMediaObject(platform=platform, sha256=digest, object_key=key)
                db.add(obj)
            busy = obj.writer_lease and await db.scalar(select(m.CrawlerTaskShard.shard_id).where(
                m.CrawlerTaskShard.lease_token == obj.writer_lease))
            if not busy:
                obj.writer_lease = run.lease
                set_status(row, 'pending')
                if not link:
                    db.add(m.WorkbuddyMedia(platform=platform, result_id=row.id, sha256=digest, role=role,
                                             size=size, object_key=obj.object_key))
                break
        await asyncio.sleep(0.5)
    try:
        added = await send(repo, run, client, obj.object_key, digest, size)
    except (MediaUnavailable, *media_store.STORAGE_ERRORS):
        async with transaction(repo, run.batch, run.lease) as (db, _):
            obj = await db.get(m.CrawlerMediaObject, (platform, digest))
            if obj and obj.writer_lease == run.lease:
                obj.writer_lease = None
        raise
    async with transaction(repo, run.batch, run.lease) as (db, current):
        obj = await db.get(m.CrawlerMediaObject, (platform, digest))
        if obj.writer_lease != run.lease:
            raise Interrupted()
        obj.writer_lease = None
        link = await db.get(m.WorkbuddyMedia, link_key)
        row = await db.get(model, job.result_id)
        if not link or not row or row.withdrawn:
            return
        link.ready = True
        # Later media can arrive without a change to clues.json.
        if job.outcome == 'skipped':
            stored = await db.get(m.WorkbuddyJob, (job.batch, job.fingerprint))
            if stored.outcome == 'skipped':
                stored.outcome = 'updated'
                stats = json.loads(current.stats)
                stats['skipped'] -= 1
                current.stats = json.dumps(stats)
                increment(current, 'updated')
        if role == 'video':
            row.video_object_key = link.object_key
        elif role == 'image':
            keys = json.loads(row.image_object_keys or '[]')
            if link.object_key not in keys:
                row.image_object_keys = json.dumps([*keys, link.object_key])
        elif not row.video_preview_key or role == 'frame':
            row.video_preview_key = link.object_key
            row.video_preview_source = 'first_frame' if role == 'frame' else 'cover'
        # The job, including any later files, determines the final status.
        set_status(row, 'pending')
        increment(current, ('videos' if role == 'video' else 'images') if added else 'reused')


def video_response(request, platform, key, download):
    from fastapi import HTTPException
    from fastapi.responses import StreamingResponse

    if not key or not re.fullmatch(rf'media/crawler-{platform}/\d{{4}}/\d{{2}}/[a-f0-9]{{32}}\.[a-z0-9]+', key):
        raise HTTPException(404, '视频尚未入库')
    client = media_store.client()
    obj = client.stat_object(media_store.BUCKET, key)
    size = obj.size
    start, end = 0, size - 1
    headers = {'Accept-Ranges': 'bytes', 'Cache-Control': 'private, no-store', 'X-Content-Type-Options': 'nosniff'}
    requested = request.headers.get('range')
    if requested:
        match = re.fullmatch(r'bytes=([0-9]{0,20})-([0-9]{0,20})', requested)
        if not match or not any(match.groups()):
            raise HTTPException(416, headers={'Content-Range': f'bytes */{size}'})
        if match[1]:
            start = int(match[1])
            end = min(end, int(match[2])) if match[2] else end
        else:
            start = max(0, size - int(match[2]))
        if start > end:
            raise HTTPException(416, headers={'Content-Range': f'bytes */{size}'})
        headers['Content-Range'] = f'bytes {start}-{end}/{size}'
    headers['Content-Length'] = str(end - start + 1)
    if download:
        headers['Content-Disposition'] = f'attachment; filename="{Path(key).name}"'

    def chunks():
        response = client.get_object(media_store.BUCKET, key, offset=start, length=end - start + 1)
        try:
            yield from response.stream(256 * 1024)
        finally:
            response.close()
            response.release_conn()
    return StreamingResponse(chunks(), status_code=206 if requested else 200, headers=headers,
                             media_type=mimetypes.guess_type(key)[0] or 'application/octet-stream')
