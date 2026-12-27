"""Hourly samples and alert transitions. All timestamps in the store are Unix seconds."""

import base64
import hashlib
import hmac
import json
import logging
import os
import sqlite3
import time
from datetime import datetime
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import ProxyHandler, Request, build_opener

from metrics import BEIJING, GIB

HOUR = 3600
WINDOW = 30 * 24 * HOUR
LIMITS = {'cpu': 'CPU 使用率', 'memory': '内存使用率', 'connections': 'MySQL 连接使用率'}
LINK = 'https://birdie.chenenlabs.com/api/ops/network-leads/operations'


def initialize(path):
    db = sqlite3.connect(path, timeout=10)
    db.row_factory = sqlite3.Row
    db.executescript('''
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS samples(hour INTEGER PRIMARY KEY, at INTEGER NOT NULL, values_json TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS bucket(id INTEGER PRIMARY KEY CHECK(id=1), contents TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS disk_watch(id INTEGER PRIMARY KEY CHECK(id=1), processed INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS events(
          id INTEGER PRIMARY KEY, code TEXT NOT NULL, kind TEXT NOT NULL, service TEXT NOT NULL,
          reason TEXT NOT NULL, started INTEGER NOT NULL, checked INTEGER NOT NULL, recovered INTEGER,
          delivery TEXT NOT NULL, recovery TEXT);
        CREATE UNIQUE INDEX IF NOT EXISTS one_incident ON events(code) WHERE recovered IS NULL;
    ''')
    return db


def cache_bucket(db, bucket):
    if bucket and 'objects' in bucket:
        db.execute('INSERT OR REPLACE INTO bucket VALUES(1,?)', (json.dumps(bucket),))


def values(snap, inventory):
    fields = {key: snap['host'].get(key) for key in ('cpu', 'memory', 'rx', 'tx', 'read', 'write')}
    for key in ('system', 'data'):
        disk = snap[key] or {}
        fields[key] = disk.get('used')
        fields[key + '_free'] = disk.get('free')
    for schema in snap['schemas']:
        fields[schema['name']] = schema['data'] + schema['indexes']
    fields.update(connections=snap['mysql'].get('percent'), slow=snap['mysql'].get('slow_queries'),
                  mysql_uptime=snap['mysql'].get('uptime'), redis=(snap['redis'] or {}).get('used_memory'),
                  bucket=(inventory or {}).get('size'), objects=(inventory or {}).get('objects'))
    return fields


def thresholds(snap):
    storage = snap['storage']
    return (storage.get('system_warn_gib') or 8, storage.get('media_warn_gib') or 12,
            storage.get('min_free_gib') or 6)


def problems(snap):
    issues = {}

    def add(code, kind, service, reason):
        issues[code] = dict(code=code, kind=kind, service=service, reason=reason)

    for row in snap['services']:
        if not row['ok']:
            add(row['key'], '服务异常', row['name'], row['reason'])
    if not snap['archive']:
        add('archive', '归档异常', '自动归档', '归档状态读取失败')
    elif snap['archive'].get('status') == 'failed':
        add('archive', '归档异常', '自动归档', '最近一次自动归档失败')
    for key, label in LIMITS.items():
        metric = snap['mysql'].get('percent') if key == 'connections' else snap['host'].get(key)
        if metric is not None and metric >= 90:
            add(key, '资源过载', 'MySQL' if key == 'connections' else 'ECS', f'{label}达到 {metric:.1f}%')
    system, media, minimum = thresholds(snap)
    for key, label, limit in [('system', '系统盘', system), ('data', '数据盘', media)]:
        disk = snap[key]
        if not disk:
            add(key, '磁盘预警', label, '挂载异常或容量读取失败')
        elif disk['free'] < limit * GIB:
            message = f"剩余 {disk['free'] / GIB:.2f} GiB，低于 {limit:g} GiB"
            if key == 'data' and disk['free'] < minimum * GIB:
                message += '，媒体上传已暂停'
            add(key, '磁盘预警', label, message)
    warnings = snap['storage'].get('warnings') or []
    if 'unavailable' in warnings:
        add('data', '磁盘预警', '数据盘', '媒体中转目录不可用，上传已暂停')
    elif 'blocked' in warnings and 'data' not in issues:
        add('data', '磁盘预警', '数据盘', f'媒体中转目录可用空间低于 {minimum:g} GiB，上传已暂停')
    elif 'media' in warnings and 'data' not in issues:
        add('data', '磁盘预警', '数据盘', f'媒体中转目录可用空间低于 {media:g} GiB')
    if 'system' in warnings and 'system' not in issues:
        add('system', '磁盘预警', '系统盘', f'系统盘可用空间低于 {system:g} GiB')
    return issues


def active(db):
    return {r['code']: dict(r) for r in db.execute('SELECT * FROM events WHERE recovered IS NULL')}


def timeline(db, days, now):
    if days not in (7, 30):
        raise ValueError('Invalid period')
    end = now // HOUR * HOUR
    start = end - (days * 24 - 1) * HOUR
    rows = db.execute('SELECT * FROM samples WHERE hour BETWEEN ? AND ? ORDER BY hour', (start, end))
    return dict(start=start, end=end, points=[dict(hour=r['hour'], **json.loads(r['values_json'])) for r in rows])


def alerts(db, now):
    rows = db.execute('SELECT * FROM events WHERE recovered IS NULL OR recovered > ? '
                      'ORDER BY recovered IS NULL DESC, checked DESC, id DESC', (now - WINDOW,))
    return [dict(r) for r in rows]


def delta(current, previous):
    if any(item.get(key) is None for item in (current, previous) for key in ('mysql_uptime', 'slow')):
        return None
    if current['mysql_uptime'] < previous['mysql_uptime'] or current['slow'] < previous['slow']:
        return None
    return current['slow'] - previous['slow']


def live(db, snap, observed=None):
    row = db.execute('SELECT contents FROM bucket').fetchone()
    snap['inventory'] = json.loads(row[0]) if row else None
    last = db.execute('SELECT * FROM samples ORDER BY hour DESC LIMIT 1').fetchone()
    snap['last_hour'] = last['hour'] if last else None
    increment = delta(values(snap, None), json.loads(last['values_json'])) if last else None
    snap['mysql'] = dict(snap['mysql'], slow_delta=increment)
    snap['storage'] = {key: value for key, value in snap['storage'].items() if key != 'transitions'}
    opened = active(db)
    snap['issues'] = []
    for code, item in problems(snap).items():
        started = opened.get(code, {}).get('started')
        if not started and item['kind'] == '磁盘预警':
            started = snap['storage'].get('alert_at')
        snap['issues'].append(dict(item, started=started or (observed or {}).get(code)))
    return snap


def read_disk_history(db, storage, since):
    """Retain alerts already cleared by the 30-second watcher between two patrols."""
    row = db.execute('SELECT processed FROM disk_watch').fetchone()
    if row:
        since = row['processed']
    changes = [entry for entry in storage.get('transitions', []) if entry['at'] > since]
    # Advance the cursor in the sample transaction. If MySQL was down, catch up next time.
    processed = max((entry['at'] for entry in changes), default=since)
    db.execute('INSERT OR REPLACE INTO disk_watch VALUES(1,?)', (processed,))
    if not changes:
        return
    names = {'system': '系统盘', 'data': '数据盘'}
    running = {code: row for code, row in active(db).items() if code in names}
    for entry in changes:
        at, change = entry['at'], entry['change']
        if change in ('sent', 'failed'):
            for row in running.values():
                row['delivery'] = '磁盘监控已发送' if change == 'sent' else '磁盘监控重试中'
            continue
        reasons = entry['reasons']
        for code in running.keys() - reasons.keys():
            event = running.pop(code)
            recovery = '待发送' if event['delivery'] == '磁盘监控已发送' else '仅记录'
            if 'id' in event:
                db.execute('UPDATE events SET checked=?,recovered=?,delivery=?,recovery=? WHERE id=?',
                           (at, at, event['delivery'], recovery, event['id']))
            else:
                db.execute('INSERT INTO events(code,kind,service,reason,started,checked,recovered,delivery,recovery) '
                           'VALUES(?,?,?,?,?,?,?,?,?)', (code, '磁盘预警', names[code], event['reason'],
                           event['started'], at, at, event['delivery'], recovery))
        for code, reason in reasons.items():
            running.setdefault(code, dict(started=at, reason=reason, delivery='磁盘监控处理'))


def save_hour(db, hour, snap, inventory):
    now = snap['at']
    db.execute('BEGIN IMMEDIATE')
    last = db.execute('SELECT * FROM samples ORDER BY hour DESC LIMIT 1').fetchone()
    if last and last['hour'] >= hour:
        return False
    previous = {}
    if last and last['hour'] == hour - HOUR:
        previous = json.loads(last['values_json'])
    elif last:
        missed = (hour - last['hour']) // HOUR - 1
        db.execute("INSERT INTO events(code,kind,service,reason,started,checked,recovered,delivery) "
                   "VALUES ('gap','监控中断','巡检服务',?,?,?,?,'记录')",
                   (f'缺少 {missed} 个整点样本', last['hour'] + HOUR, now, now))
    metrics = values(snap, inventory)
    metrics['slow_delta'] = delta(metrics, previous)
    read_disk_history(db, snap['storage'], last['at'] if last else now)
    cache_bucket(db, inventory)
    db.execute('INSERT INTO samples VALUES(?,?,?)', (hour, now, json.dumps(metrics)))
    db.execute('DELETE FROM samples WHERE hour <= ?', (hour - WINDOW,))
    db.execute('DELETE FROM events WHERE recovered <= ?', (now - WINDOW,))
    opened = active(db)
    issues = problems(snap)
    for code, item in issues.items():
        started = now
        if code in LIMITS and code not in opened:
            if (previous.get(code) or 0) < 90:
                continue
            started = last['at']
        delivery = '待发送'
        if item['kind'] == '磁盘预警':
            started = snap['storage'].get('alert_at') or now
            delivery = {True: '磁盘监控已发送', False: '磁盘监控重试中'}.get(snap['storage'].get('sent'), '磁盘监控处理')
        elif code in opened:
            delivery = opened[code]['delivery']
        if code in opened:
            db.execute('UPDATE events SET checked=?,reason=?,delivery=? WHERE id=?',
                       (now, item['reason'], delivery, opened[code]['id']))
        else:
            # A failed recovery message is stale once a new incident has begun.
            db.execute("UPDATE events SET recovery='异常复发，停止重试' WHERE code=? AND recovered IS NOT NULL "
                       "AND recovery IN ('待发送','失败')", (code,))
            db.execute('INSERT INTO events(code, kind, service, reason, started, checked, delivery) '
                       'VALUES(?,?,?,?,?,?,?)', (code, item['kind'], item['service'], item['reason'], started, now, delivery))
    for code, event in opened.items():
        if code in issues or (code in LIMITS and metrics[code] is None):
            continue
        if code == 'archive' and (snap.get('archive') or {}).get('status') == 'running':
            continue
        # The existing 30-second watcher sends the warning and only logs recovery locally.
        recovery = '待发送'
        if event['kind'] == '磁盘预警' and event['delivery'] != '磁盘监控已发送':
            recovery = '仅记录'
        db.execute('UPDATE events SET checked=?,recovered=?,recovery=? WHERE id=?',
                   (now, now, recovery, event['id']))
    return True


def send_dingtalk(title, text):
    url = urlsplit(os.environ['MEDIACRAWLER_DINGTALK_FAMILY_WEBHOOK'])
    secret = os.environ['MEDIACRAWLER_DINGTALK_FAMILY_SECRET']
    if (url.scheme, url.netloc, url.path) != ('https', 'oapi.dingtalk.com', '/robot/send') or not secret:
        raise ValueError('Invalid robot configuration')
    timestamp = str(int(time.time() * 1000))
    signature = hmac.new(secret.encode(), f'{timestamp}\n{secret}'.encode(), hashlib.sha256).digest()
    query = urlencode(dict(access_token=parse_qs(url.query)['access_token'][0], timestamp=timestamp,
                           sign=base64.b64encode(signature)))
    body = json.dumps(dict(msgtype='markdown', markdown=dict(title=title, text=text))).encode()
    request = Request('https://oapi.dingtalk.com/robot/send?' + query, data=body,
                      headers={'Content-Type': 'application/json'})
    with build_opener(ProxyHandler({})).open(request, timeout=6) as response:
        return response.status == 200 and str(json.load(response).get('errcode')) == '0'


def dispatch(db, send=send_dingtalk, *, pending_only=False, now=None):
    # Deliver a single digest for simultaneous failures (including dependent services).
    for recovery in (False, True):
        field = 'recovery' if recovery else 'delivery'
        eligible = ('待发送',) if pending_only else ('待发送', '失败')
        rows = [r for r in alerts(db, now or int(time.time())) if bool(r['recovered']) == recovery and r[field] in eligible]
        if not rows:
            continue
        title = '鸟宝回家 · ' + ('运维恢复' if recovery else '运维告警')
        lines = [f'### {title}', datetime.now(BEIJING).strftime('%Y-%m-%d %H:%M 北京时间')]
        for row in rows:
            suffix = '，已恢复' if recovery else ''
            lines.append(f"- {row['service']} · {row['reason']}{suffix}")
        lines.append(f'[查看运维管理]({LINK})')
        try:
            ok = send(title, '\n\n'.join(lines))
        except Exception as exc:
            logging.warning('Delivery failed (%s)', type(exc).__name__)
            ok = False
        with db:
            db.executemany(f'UPDATE events SET {field}=? WHERE id=?',
                           [('已发送' if ok else '失败', r['id']) for r in rows])
