"""Filter task hits while retaining original posts and their media for governance."""
import json
import re
import time
from dataclasses import dataclass
from datetime import timedelta

from sqlalchemy import delete, select

from api.services import intake_review
from api.services.task_store import utcnow
from database import bird_classification as birds, lead_state, task_models as m

Marker = m.CrawlerContentExclusion
TTL = timedelta(days=7)
STRONG_OTHER = {'游戏、商品或其他主题', '非鸟类物品或宠物', '其他宠物、推广或观鸟', '非鸟类捡拾事件', '观鸟记录'}
LEAD = re.compile(r'捡到.{0,6}(?:鸟|鹦鹉|玄凤|虎皮)|认领|寻主|谁家|失主|收留|求助|救助|送养|领养|'
                  r'目击|丢失|寻鸟|走失|飞丢|飞走|飞来|飞进|抓到|脚环|找主人|带回家|受伤')
IMAGE_DEPENDENT = re.compile(r'见图|看图|如图|图中|看照片|看视频|详见图片')


@dataclass(frozen=True)
class Decision:
    category: str
    method: str
    reason: str

    @property
    def excluded(self):
        return self.category == birds.OTHER


def uncertain(reason):
    return Decision(birds.UNKNOWN, '待人工复核', reason)


def local_decision(item):
    text = birds.source_text(item)
    body = birds.normalized(item.get('desc') or item.get('content') or '')
    if not item.get('_complete', True) or not body:
        return uncertain('缺少完整正文')
    main = birds.TOPIC.sub(' ', text)
    category, reason = birds.rules(text, main, birds.species_names(text), False)
    if reason == '明确交易广告':
        return Decision(category, '规则', reason)
    if category and category not in (birds.OTHER, birds.UNKNOWN):
        return Decision(category, '规则', reason)
    if IMAGE_DEPENDENT.search(main) or len(text) > 1400:
        return uncertain('需要查看图片或完整原文')
    if category == birds.OTHER and reason in STRONG_OTHER and not LEAD.search(text):
        body_category, body_reason = birds.rules(body, birds.TOPIC.sub(' ', body), birds.species_names(body), False)
        if body_category == birds.OTHER and body_reason in STRONG_OTHER:
            return Decision(category, '规则', reason)
    return None  # Missing or weak evidence goes to the scheduler, never straight to exclusion.


def visible(item):
    raw = item.get('_media_raw') or item
    card = raw.get('note_card') or raw
    title = birds.normalized(card.get('display_title') or card.get('title') or item.get('title'))
    version = card.get('last_update_time') or card.get('update_time') or card.get('edit_at')
    return birds.fingerprint(title) if title else None, str(version)[:64] if version else None


def matches(marker, item, *, complete=False):
    if marker.revision != birds.REVISION or marker.expires_at <= utcnow():
        return False
    title_hash, version = visible(item)
    if (title_hash and marker.title_hash != title_hash) or (version and marker.visible_version != version):
        return False
    if marker.platform == 'dy' and item.get('desc'):
        return marker.text_hash == birds.fingerprint(birds.source_text(item))
    return not complete or marker.text_hash == birds.fingerprint(birds.source_text(item))


async def invalidate(db, platform, identity):
    await db.execute(delete(Marker).where(Marker.platform == platform, Marker.content_id == identity))
    job = m.CrawlerIntakeReview
    await db.execute(delete(job).where(job.platform == platform, job.content_id == identity))


async def remember(db, key, item, decision):
    marker = await db.get(Marker, key)
    if marker and matches(marker, item, complete=True):
        return False
    if not marker:
        marker = Marker(**key)
        db.add(marker)
    marker.title_hash, marker.visible_version = visible(item)
    marker.category, marker.method = decision.category, decision.method
    marker.text_hash = birds.fingerprint(birds.source_text(item))
    marker.revision = birds.REVISION
    marker.decided_at = utcnow()
    marker.expires_at = marker.decided_at + TTL
    return True


def scope(platform, identity, source):
    return dict(platform=platform, content_id=str(identity), source_id=source.source_id, grant_version=source.version)


async def may_fetch_description():
    """A missing Douyin description is optional when this search lacks detail permission."""
    from database import task_mapping as ctx
    from api.services.source_control import account_block
    if not ctx.active():
        return False
    async with ctx.ownership() as (db, task, shard):
        if not json.loads(task.storage_json).get('exclude_irrelevant'):
            return False
        source = await lead_state.grant(db, task, shard)
        account = await db.get(m.CrawlerAccount, shard.account_id)
        return not account_block(account, source, task.platform, {'detail'}, utcnow())


async def skip_detail(platform, identity, item=None, *, count=True):
    from database import task_mapping as ctx
    if not ctx.active():
        return False
    async with ctx.ownership() as (db, task, shard):
        if platform != task.platform or not json.loads(task.storage_json).get('exclude_irrelevant'):
            return False
        source = await lead_state.grant(db, task, shard)
        marker = await db.get(Marker, scope(platform, identity, source))
        if not marker:
            return False
        model, _, field = ctx.TABLES[platform]
        archived = await db.scalar(select(model.id).where(getattr(model, field) == str(identity)))
        if not archived or not matches(marker, item or {}, complete=bool(item and item.get('_complete'))):
            await db.delete(marker)
            return False
        if count:
            await intake_review.count(db, task.task_id, task.run_number, skipped_details=1)
        return True


async def skip_note(identity, candidate, observation):
    """Search titles are hints. Only an explicitly complete body can supply new evidence."""
    card = candidate.get('note_card') or candidate
    if not card.get('desc') or card.get('is_complete') is not True:
        return await skip_detail('xhs', identity, candidate)
    note = {**card, 'title': card.get('title') or card.get('display_title'),
            '_complete': True, '_observation': observation}
    return await skip_detail('xhs', identity, note)


async def prepare(platform, identity, item):
    """Return a decision or None when this item follows the ordinary admission path."""
    from database import task_mapping as ctx
    from config.task_filters import rejection_reason

    if not ctx.active() or lead_state.explicit_withdrawal(item):
        return None
    async with ctx.ownership() as (db, task, shard):
        if platform != task.platform:
            raise ctx.BoundaryExit('authorization')
        if not json.loads(task.storage_json).get('exclude_irrelevant'):
            return None
        source = await lead_state.grant(db, task, shard)
        if platform != 'xhs':
            # Douyin and ordinary Weibo search cards can be rejected without a detail page.
            await lead_state.query_hits(db, task, shard, [str(identity)])
        observation = item.get('_observation')
        if isinstance(observation, lead_state.Observation) and (observation.lease, observation.source_id,
                observation.grant) != (shard.lease_token, source.source_id, source.version):
            raise ctx.BoundaryExit('authorization')
        if rejection_reason(platform, item, json.loads(task.filters_json), [], reference_time=task.started_at) == '发布时间':
            return None
        key = scope(platform, identity, source)
        model, _, field = ctx.TABLES[platform]
        row = await db.scalar(select(model).where(getattr(model, field) == str(identity)))
        if row and (row.bird_method == '人工复核' or row.withdrawn or row.lead_status in ('verified', 'review')):
            return None
        marker = await db.get(Marker, key)
        if marker and matches(marker, item, complete=True):
            return Decision(birds.OTHER, marker.method, '复用有效判定')
        if marker:
            await db.delete(marker)
            await db.flush()
        if (row and row.bird_input_hash == birds.fingerprint(birds.source_text(item))
                and (row.bird_category not in (None, birds.OTHER) or row.bird_ai_status == '待人工复核')):
            return None
        decision = local_decision(item)
        if decision:
            return decision
        job_key = await intake_review.submit(db, task, source, str(identity), item, birds.REVISION, visible(item))

    category, reason = await intake_review.wait(job_key)
    if not category or (category == birds.OTHER and LEAD.search(birds.source_text(item))):
        return uncertain(reason if not category else '模型与线索提示冲突')
    decision = Decision(category, '豆包校阅', reason)
    if decision.excluded:
        async with ctx.ownership() as (db, task, shard):
            source = await lead_state.grant(db, task, shard)
            if key != scope(platform, identity, source):
                raise ctx.BoundaryExit('authorization')
            # An operator can review the post while the model is working.
            row = await db.scalar(select(model).where(getattr(model, field) == str(identity)))
            if row and (row.bird_method == '人工复核' or row.lead_status in ('verified', 'review')):
                return None
    return decision


async def annotate(db, task, row, decision):
    if not decision or not row or row.bird_method == '人工复核' or row.withdrawn:
        return
    values = birds.annotate(vars(row), task.platform, False, None,
                            (decision.category, decision.method, decision.reason))
    values['bird_ai_status'] = '已校阅' if decision.method == '豆包校阅' else None
    if '已解决' in values['bird_tags'].split('、'):
        if row.lead_status in lead_state.OPEN_STATES:
            row.lead_status = 'resolved'
    elif decision.category == birds.UNKNOWN:
        values.update(bird_review=True, bird_ai_status='待校阅')
        details = json.loads(values['bird_details'])
        details.update(code='intake_review', message=decision.reason)
        values['bird_details'] = json.dumps(details, ensure_ascii=False)
        await intake_review.count(db, task.task_id, task.run_number, pending_review=1)
    values['bird_updated_at'] = max(int(time.time() * 1000), (row.bird_updated_at or 0) + 1)
    for field, value in values.items():
        setattr(row, field, value)
