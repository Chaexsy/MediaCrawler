"""Short-lived encrypted review requests. Only the scheduler calls the model."""
import asyncio
import json
import logging
import os
import time
from datetime import timedelta
from decimal import Decimal, InvalidOperation
from uuid import uuid4

import httpx
from sqlalchemy import delete, or_, select

from database import bird_classification as birds, task_models as m
from . import bird_model, model_usage
from .governance_monitor import INSTANCE
from .secrets import decrypt_secret, encrypt_secret
from .task_store import get_task_repository, utcnow

Job = m.CrawlerIntakeReview
WAIT_SECONDS = 30
LOG = logging.getLogger(__name__)


async def count(db, task_id, run_number, **increments):
    run = await db.get(m.CrawlerTaskRun, (task_id, run_number))
    if not run or run.summary_json:
        return
    counters = json.loads(run.intake_json or '{"partial":true}')
    for name, amount in increments.items():
        counters[name] = counters.get(name, 0) + amount
    run.intake_json = json.dumps(counters)


def billing(usage):
    result = {name: usage[name] for name in ('prompt_tokens', 'completion_tokens') if name in usage}
    try:
        rates = [Decimal(os.environ[name]) for name in ('BIRD_MODEL_INPUT_CNY_PER_MILLION',
                                                       'BIRD_MODEL_OUTPUT_CNY_PER_MILLION')]
        if all(rate.is_finite() and rate >= 0 for rate in rates):
            result['cost_micro_cny'] = round(usage['prompt_tokens'] * rates[0] + usage['completion_tokens'] * rates[1])
            return result
    except (KeyError, InvalidOperation, OverflowError):
        pass
    result['unpriced_calls'] = 1
    return result


def finish(job, category=None, reason=None):
    job.state = 'done'
    job.category, job.reason = category, reason
    job.payload = job.claim_token = job.lease_until = None
    # Retain only a compact outcome for retries of the same observation.
    job.expires_at = utcnow() + timedelta(minutes=10 if category else 1)


async def enabled(db):
    beat = await db.get(m.RuntimeHeartbeat, INSTANCE)
    return bool(beat and beat.accepting_tasks and beat.seen_at > utcnow() - timedelta(seconds=120))


async def submit(db, task, source, identity, row, revision, visible):
    digest = birds.fingerprint(birds.source_text(row))
    key = birds.fingerprint(json.dumps([task.task_id, task.run_number, task.platform, identity,
                                       source.source_id, source.version, revision, visible, digest]))
    job = await db.get(Job, key)
    now = utcnow()
    if job and job.expires_at > now:
        return key
    if not await enabled(db):
        return None
    text = bird_model.excerpt(row)
    body = bird_model.excerpt({'content': row.get('desc') or row.get('content')})
    if not text or not os.getenv('MEDIACRAWLER_SESSION_KEY'):
        return None
    if not job:
        job = Job(review_key=key, task_id=task.task_id, run_number=task.run_number,
                  platform=task.platform, content_id=identity)
        db.add(job)
    job.payload = encrypt_secret(json.dumps([text, body], ensure_ascii=False))
    job.state = 'queued'
    job.category = job.reason = job.claim_token = job.lease_until = None
    job.deadline = now + timedelta(seconds=WAIT_SECONDS)
    job.expires_at = job.deadline
    return key


async def wait(key):
    from database.task_mapping import boundary

    if not key:
        return None, '治理服务未就绪或已暂停'
    repo = get_task_repository()
    deadline = time.monotonic() + WAIT_SECONDS
    while time.monotonic() < deadline:
        await boundary()
        async with repo.sessions() as db:
            job = await db.get(Job, key)
            if not job or utcnow() >= job.expires_at:
                break
            if job.state == 'done':
                return job.category, job.reason
            if not await enabled(db):
                return None, '治理服务暂停'
        await asyncio.sleep(min(0.4, max(0, deadline - time.monotonic())))
    return None, '校阅等待超时'


def ready(now):
    return select(Job).where(or_(Job.state == 'queued',
        (Job.state == 'running') & (Job.lease_until <= now)), Job.deadline > now).order_by(Job.deadline).limit(1)


async def review_one(repo):
    async with repo.write() as db:
        job = await db.scalar(ready(utcnow()))
        if not job:
            return False
        if not await enabled(db) or not bird_model.configuration():
            finish(job, reason='校阅服务不可用')
            return True
        try:
            text, body = json.loads(decrypt_secret(job.payload))
        except ValueError:
            finish(job, reason='待校阅文本不可用')
            return True
        token = str(uuid4())
        job.claim_token, job.state = token, 'running'
        job.lease_until = utcnow() + timedelta(seconds=20)
        await count(db, job.task_id, job.run_number, ai_calls=1)
    usage = {}
    category, reason = None, '校阅失败'
    try:
        remaining = (job.deadline - utcnow()).total_seconds()
        async with asyncio.timeout(max(0, remaining)), httpx.AsyncClient(timeout=15, trust_env=False) as client:
            answer, error = await bird_model.classify(client, {'content': text}, 'content', job.platform, usage=usage)
        if answer and not error:
            label, evidence, certain = answer
            if (certain is True and label in birds.CATEGORIES and label != birds.UNKNOWN
                    and '[已隐藏]' not in evidence and bird_model.evidence_in_text(evidence, text)
                    and (label != birds.OTHER or bird_model.evidence_in_text(evidence, body))):
                category, reason = label, '模型结论确定，原文证据校验通过'
            else:
                reason = '证据不足或需要结合图片'
    except TimeoutError:
        reason = '模型请求超时'
    except Exception as exc:
        LOG.warning('入库前校阅失败 (%s)', type(exc).__name__)
    async with repo.write() as db:
        current = await db.get(Job, job.review_key)
        await model_usage.record(db, [usage])
        await count(db, job.task_id, job.run_number, **billing(usage))
        if current and current.claim_token == token:
            if current.deadline <= utcnow() or not await enabled(db):
                finish(current, reason='校阅超时或暂停')
            else:
                finish(current, category, reason)
    return True


async def run(repo):
    cleanup_at = 0
    while True:
        try:
            if time.monotonic() >= cleanup_at:
                async with repo.write() as db:
                    await db.execute(delete(Job).where(Job.expires_at <= utcnow()))
                    await db.execute(delete(m.CrawlerContentExclusion).where(m.CrawlerContentExclusion.expires_at <= utcnow()))
                cleanup_at = time.monotonic() + 10
            async with repo.sessions() as db:
                waiting = await db.scalar(ready(utcnow()).with_only_columns(Job.review_key))
            if waiting:
                await asyncio.gather(review_one(repo), review_one(repo))
                continue
        except Exception as exc:
            LOG.warning('入库前校阅队列稍后重试 (%s)', type(exc).__name__)
        await asyncio.sleep(0.5)
