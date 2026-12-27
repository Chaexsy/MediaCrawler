"""Resolve Workbuddy observations against canonical posts, independently of browser leases."""
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re
import time
from urllib.parse import urlsplit

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from api.services.secrets import decrypt_secret, encrypt_secret
from config.regions import note_region, region_from_text
from config.task_filters import LOCAL_TIME
from database import lead_state, task_models as m
from tools.user_hash import mask_nickname
from workbuddy_pc.scanner import strings

ALPHABET = '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ'
PROVIDERS = {'xhs': 'xiaohongshu.com', 'dy': 'douyin.com', 'wb': 'weibo.com'}
CHANNEL = 'workbuddy'
FIRST_IMPORT = 'Workbuddy 首次收录'


def weibo_mid(token):
    if not re.fullmatch(r'[a-zA-Z0-9]{5,12}', token):
        return None
    parts = []
    for end in range(len(token), 0, -4):
        group = token[max(0, end - 4):end]
        number = 0
        for symbol in group:
            number = number * 62 + ALPHABET.index(symbol)
        if number >= 10_000_000 or end <= 4 and group.startswith('0'):
            return None
        parts.append(str(number) if end <= 4 else str(number).zfill(7))
    return ''.join(reversed(parts))


def business_id(platform, url):
    try:
        parsed = urlsplit(str(url).strip())
        host = parsed.hostname or ''
    except ValueError:
        return None
    domain = PROVIDERS[platform]
    if parsed.scheme not in ('http', 'https') or parsed.username:
        return None
    path = parsed.path.rstrip('/')
    if platform == 'wb' and host in ('m.weibo.cn', 'weibo.cn'):
        result = re.fullmatch(r'/(?:detail|status)/(\d{12,22})', path)
        return result[1] if result else None
    if host != domain and not host.endswith('.' + domain):
        return None
    if platform == 'xhs':
        result = re.fullmatch(r'/(?:explore|search_result|discovery/item)/([a-fA-F0-9]{24})', path)
        return result[1].lower() if result else None
    if platform == 'dy':
        result = re.fullmatch(r'/(?:video|note)/([0-9]{15,22})', path)
        return result[1] if result else None
    result = re.fullmatch(r'/(?:\d+|detail|status)/([0-9a-zA-Z]+)', path)
    if result:
        return result[1] if re.fullmatch(r'\d{13,22}', result[1]) else weibo_mid(result[1])


def digest(value):
    wire = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(wire.encode()).hexdigest()


def clean(value):
    text = str(value or '').strip()
    if text in ('无', '不详', '暂无', '未知', 'None', '-', '—') or re.match(r'^未(取得|显示|获取|提及|说明|知晓|识别|下载)', text):
        return ''
    return text


def parse_date(value, anchor=None):
    text = clean(value)
    try:
        if anchor and (match := re.fullmatch(r'(今天|昨天|前天)\s*(\d\d?):(\d\d)', text)):
            days = ('今天', '昨天', '前天').index(match[1])
            return (anchor - timedelta(days=days)).replace(hour=int(match[2]), minute=int(match[3]), second=0, microsecond=0)
        if anchor and (match := re.fullmatch(r'(\d{1,2})月(\d{1,2})日\s+(\d\d?):(\d\d)', text)):
            parsed = datetime(anchor.year, *map(int, match.groups()), tzinfo=LOCAL_TIME)
            if parsed > anchor + timedelta(days=1):
                parsed = parsed.replace(year=anchor.year - 1)
            return parsed
        if re.fullmatch(r'\d{4}-\d{2}-\d{2}（.*）', text):
            text = text[:10]
        parsed = datetime.fromisoformat(text)
        return parsed.astimezone(LOCAL_TIME) if parsed.tzinfo else parsed.replace(tzinfo=LOCAL_TIME)
    except (ValueError, OverflowError):
        return None


def values_for(platform, identity, raw, day):
    search = parse_date(raw.get('检索时间')) or parse_date(day)
    posted = parse_date(raw.get('发布时间')) or parse_date(raw.get('发布时间原文'), search)
    title, body = clean(raw.get('标题')), clean(raw.get('正文文字'))
    nickname = clean(raw.get('作者昵称'))
    place = clean(raw.get('详细地点'))
    city = clean(raw.get('城市'))
    video = raw.get('内容类型') == '视频'
    data = dict(nickname=nickname if platform == 'xhs' or not nickname else mask_nickname(nickname))
    if platform == 'xhs':
        data.update(title=title, desc=body, type='video' if video else 'normal', location=place,
                    ip_location=clean(raw.get('IP属地'))[:64], tag_list=','.join(strings(raw.get('话题标签'))),
                    note_url=f'https://www.xiaohongshu.com/explore/{identity}')
    elif platform == 'dy':
        kind = 'video' if video else 'note'
        data.update(title=title, desc=body, aweme_type='0' if video else '68',
                    aweme_url=f'https://www.douyin.com/{kind}/{identity}')
    else:
        data.update(content=body or title, note_url=f'https://m.weibo.cn/detail/{identity}')
    if posted:
        if platform == 'xhs':
            data['time'] = int(posted.timestamp() * 1000)
        else:
            data['create_time'] = int(posted.timestamp())
        if platform == 'wb':
            data['create_date_time'] = posted.strftime('%Y-%m-%d %H:%M:%S')
    for key, symbol in [('liked_count', '赞'), ('collected_count', '藏'), ('comment_count', '评'), ('share_count', '转')]:
        match = re.search(symbol + r'\s*(\d+)(?![\d.万千])', clean(raw.get('互动数据')))
        if match:
            if platform == 'wb':
                key = {'comment_count': 'comments_count', 'share_count': 'shared_count'}.get(key, key)
            data[key] = match[1]
    region = region_from_text(' '.join([city, place])) if city or place else None
    if region:
        data.update(region, region_source='workbuddy')
    else:
        data.update(note_region(data))
    return {k: v for k, v in data.items() if v}


async def register_source(db, platform, identity, channel, when, keywords):
    source = await db.get(m.ContentSource, (platform, identity, channel))
    created = source is None
    if created:
        source = m.ContentSource(platform=platform, business_id=identity, channel=channel,
                                 first_seen_at=when, last_seen_at=when, keywords='[]', conflicts='[]')
        db.add(source)
    else:
        source.first_seen_at = min(when, source.first_seen_at)
        source.last_seen_at = max(when, source.last_seen_at)
    merged = list(dict.fromkeys(json.loads(source.keywords) + [v for v in keywords if v]))
    source.keywords = json.dumps(merged, ensure_ascii=False)
    return source, created


def conflicts(source, previous, incoming):
    fields = set(json.loads(source.conflicts))
    for key in ('title', 'desc', 'content', 'city', 'province', 'location'):
        a, b = clean(previous.get(key)), clean(incoming.get(key))
        if a and b and a not in b and b not in a:
            fields.add(key)
    source.conflicts = json.dumps(sorted(fields))
    return bool(fields)


async def online_observation(db, platform, identity, row, previous, values, when, keywords):
    imported = await db.get(m.ContentSource, (platform, identity, CHANNEL))
    _, first = await register_source(db, platform, identity, 'glimmer', when, keywords)
    if imported:
        for field in ('title', 'desc', 'content', 'nickname', 'location', 'ip_location'):
            if previous.get(field) and not clean(values.get(field)):
                values.pop(field, None)
        if conflicts(imported, previous, values) and row.lead_status == 'pending':
            row.lead_status = 'review'
        has_place = values.get('location') and values.get('region_source') in ('app_location', 'place')
        loses_city = previous.get('city') and not values.get('city')
        if previous.get('app_location_label') or (previous.get('region_source') == 'workbuddy' and (not has_place or loses_city)):
            for field in ('province', 'city', 'region_source', 'region_evidence', 'location', 'app_location_label'):
                values.pop(field, None)
    return bool(imported and first)


def merge(row, data, online, source, *, latest):
    previous = vars(row).copy()
    changed = set()
    if row.withdrawn or row.lead_status not in lead_state.OPEN_STATES:
        return changed
    if online and conflicts(source, previous, data) and row.lead_status == 'pending':
        row.lead_status = 'review'
        changed.add('lead_status')
    preserve_place = previous.get('app_location_label') or previous.get('region_source') == 'app_location'
    allow_place = not preserve_place and (not previous.get('city') or not online and latest)
    if online and previous.get('province') and data.get('province') != previous.get('province') and previous.get('region_source') == 'place':
        allow_place = False
    for key, value in data.items():
        if key not in row.__table__.c or previous.get(key) == value:
            continue
        if key == 'location':
            if preserve_place or (previous.get(key) and previous[key] not in value and not allow_place):
                continue
        elif key in ('province', 'city', 'region_evidence', 'region_source'):
            if not allow_place or previous.get('province') and not data.get('province'):
                continue
        elif previous.get(key) and (online or not latest):
            continue
        setattr(row, key, value)
        changed.add(key)
    if changed & lead_state.BUSINESS_FIELDS:
        row.reusable_detail = False
    return changed


async def ingest(db, entry):
    """Called under the same short queue transaction as the normal online writer."""
    from database.task_mapping import TABLES

    platform, day, raw = entry['platform'], entry['day'], entry['raw']
    identity = business_id(platform, raw.get('笔记链接'))
    version = digest([platform, day, raw])
    observation = await db.get(m.WorkbuddyObservation, version)
    if observation and observation.deleted:
        return None, 'skipped'
    already_linked = observation and observation.business_id
    if already_linked:
        identity = observation.business_id
    stamp = parse_date(raw.get('更新时间')) or parse_date(raw.get('检索时间')) or parse_date(day)
    when = stamp.astimezone(timezone.utc).replace(tzinfo=None)
    if not observation:
        db.add(m.WorkbuddyObservation(fingerprint=version, platform=platform, business_id=identity,
               discovery_date=day, clue_id=clean(raw.get('clue_id'))[:128], observed_at=when,
               raw_encrypted=encrypt_secret(json.dumps(raw, ensure_ascii=False))))
    elif observation.business_id is None and identity:
        observation.business_id = identity
    if not identity:
        return None, 'review'
    model, _, key = TABLES[platform]
    lookup = select(model).where(getattr(model, key) == identity)
    row = await db.scalar(lookup)
    if already_linked and row:
        return row, 'skipped'
    online = await db.get(m.ContentSource, (platform, identity, 'glimmer'))
    keywords = strings(raw.get('命中关键词'))
    source, found = await register_source(db, platform, identity, CHANNEL, when, keywords)
    fresh = row is None
    if row and found and not online:
        # Older non-task writers can create a post without a source marker after migration.
        ts = row.add_ts or int(time.time())
        first_seen = datetime.utcfromtimestamp(ts / 1000 if ts > 10**11 else ts)
        online, _ = await register_source(db, platform, identity, 'glimmer', first_seen, [row.source_keyword])
    if fresh:
        raw_media = any(strings(raw.get(key)) for key in ('图片本地路径', '原始图片URL列表', '视频本地路径', '视频URL'))
        expects_media = raw_media or raw.get('内容类型') in ('图文', '视频')
        media_status = 'pending' if entry['media'] else ('missing' if expects_media else 'none')
        row = model(**{key: identity}, add_ts=int(time.time() * 1000), lead_status='pending', withdrawn=False,
                    content_version=0, reusable_detail=False, media_status=media_status, image_object_keys='[]')
        try:
            async with db.begin_nested():
                db.add(row)
                await db.flush()
        except IntegrityError:
            row = await db.scalar(lookup.with_for_update())
            if not row:
                raise
            fresh, online = False, True
    data = values_for(platform, identity, raw, day)
    if not online:
        data['source_keyword'] = '、'.join(json.loads(source.keywords))
    changed = merge(row, data, online, source, latest=when >= source.last_seen_at)
    if fresh or changed:
        lead_state.change(db, row, platform, identity, changed, FIRST_IMPORT if fresh else 'Workbuddy 补充记录')
    if fresh:
        return row, 'new'
    if found:
        return row, 'linked'
    return row, 'updated'


async def details(db, platform, identity):
    source = m.ContentSource
    observations = m.WorkbuddyObservation
    channels = await db.scalars(select(source).where(source.platform == platform, source.business_id == identity))
    history = await db.scalars(select(observations).where(observations.platform == platform,
        observations.business_id == identity, observations.deleted.is_(False)).order_by(observations.observed_at.desc()))
    versions = []
    for record in history:
        raw = json.loads(decrypt_secret(record.raw_encrypted))
        public = {k: raw[k] for k in ('匹配类型', '内容类型', '标题', '正文文字', '鹦鹉品种', '颜色/特征', 'IP属地',
                  '详细地点', '城市', '发布时间原文', '发布时间', '话题标签', '互动数据', '备注', '首次发现日期',
                  '检索时间', '命中关键词', '更新时间') if raw.get(k)}
        if nickname := clean(raw.get('作者昵称')):
            public['作者昵称'] = nickname if platform == 'xhs' else mask_nickname(nickname)
        versions.append(dict(clue_id=record.clue_id, day=record.discovery_date, fields=public))
    return dict(sources=[dict(channel=s.channel, first_seen_at=s.first_seen_at.isoformat() + 'Z',
                last_seen_at=s.last_seen_at.isoformat() + 'Z', keywords=json.loads(s.keywords),
                conflicts=json.loads(s.conflicts)) for s in channels], observations=versions)
