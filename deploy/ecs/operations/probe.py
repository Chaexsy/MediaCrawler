"""Fixed, read-only queries run inside the two applications with their own clients."""

import json
import os
import sys
import time
from datetime import datetime


def disk_transitions(entries):
    """Translate only the known disk watcher messages. Never forward governance log text."""
    transitions = []
    for entry in reversed(entries if isinstance(entries, list) else []):
        if not isinstance(entry, dict):
            continue
        text = str(entry.get('message', ''))
        if text == '磁盘容量已恢复正常':
            change = 'recovered'
        elif text == '磁盘告警已送达钉钉':
            change = 'sent'
        elif text.startswith('磁盘告警未确认送达'):
            change = 'failed'
        elif text.startswith(('媒体中转盘剩余', '媒体中转盘不可用', '系统盘剩余')):
            change = 'warning'
        else:
            continue
        try:
            at = int(datetime.fromisoformat(entry['time'].replace('Z', '+00:00')).timestamp())
        except (KeyError, ValueError, TypeError, AttributeError):
            continue
        reasons = {}
        if '系统盘剩余' in text:
            reasons['system'] = '系统盘剩余空间低于预警值'
        if '媒体中转盘不可用' in text:
            reasons['data'] = '媒体中转盘不可用，上传已暂停'
        elif '媒体中转盘剩余' in text:
            reasons['data'] = '媒体中转盘空间不足' + ('，上传已暂停' if '暂停' in text else '')
        transitions.append(dict(at=at, change=change, reasons=reasons))
    return transitions


def mysql(crawler):
    import pymysql

    if crawler:
        config = {key: os.environ["MYSQL_DB_" + field] for key, field in (
            ("user", "USER"), ("host", "HOST"), ("password", "PWD"), ("database", "NAME"))}
        config["port"] = int(os.environ["MYSQL_DB_PORT"])
    else:
        from app.config import settings
        config = dict(host=settings.mysql_host, port=settings.mysql_port, database=settings.mysql_database,
                      user=settings.mysql_user, password=settings.mysql_password)
    start = time.monotonic()
    with pymysql.connect(**config, connect_timeout=2, read_timeout=3, write_timeout=2,
                         charset="utf8mb4") as db, db.cursor() as cur:
        cur.execute("START TRANSACTION READ ONLY")
        cur.execute("SELECT VERSION(), @@max_connections")
        version, maximum = cur.fetchone()
        result = dict(ms=round(1000 * (time.monotonic() - start), 1), version=version, maximum=maximum)
        cur.execute("SHOW GLOBAL STATUS WHERE Variable_name IN ('Threads_connected','Threads_running',"
                    "'Slow_queries','Uptime')")
        result.update({name.lower(): int(value) for name, value in cur.fetchall()})
        result['percent'] = 100 * result['threads_connected'] / maximum
        cur.execute("SELECT COUNT(*), SUM(data_length), SUM(index_length) FROM information_schema.tables "
                    "WHERE table_schema=DATABASE() AND table_type='BASE TABLE'")
        tables, data, indexes = cur.fetchone()
        result['schema'] = dict(name=config['database'], tables=tables, data=int(data or 0), indexes=int(indexes or 0))
        if crawler:
            cur.execute("SELECT instance, TIMESTAMPDIFF(SECOND,seen_at,UTC_TIMESTAMP()) FROM crawler_runtime "
                        "WHERE role IN ('worker','scheduler') AND seen_at >= UTC_TIMESTAMP() - INTERVAL 1 HOUR")
            result['beats'] = dict(cur.fetchall())
            cur.execute("SELECT environment_json FROM crawler_runtime WHERE instance='bird-governance'")
            row = cur.fetchone()
            try:
                state = json.loads(row[0] or '{}') if row else {}
            except (TypeError, ValueError):
                state = {}
            if not isinstance(state, dict):
                state = {}
            storage = state.get('storage') or {}
            alert = state.get('disk_alert') or {}
            result['storage'] = {k: storage.get(k) for k in (
                'system_warn_gib', 'media_warn_gib', 'min_free_gib', 'checked_at')}
            result['storage']['warnings'] = [code for code in ('system', 'media', 'blocked', 'unavailable')
                                             if code in (storage.get('warnings') or {})]
            result['storage']['sent'] = alert.get('sent')
            result['storage']['alert_at'] = int(alert['at']) if alert.get('at') else None
            result['storage']['transitions'] = disk_transitions(state.get('logs'))
    return result


def redis_metrics():
    import redis
    from app.config import settings

    connection = redis.Redis.from_url(settings.redis_url, socket_connect_timeout=2, socket_timeout=2)
    start = time.monotonic()
    connection.ping()
    result = dict(ms=round(1000 * (time.monotonic() - start), 1))
    info = connection.info()
    result.update({k: info[k] for k in ('redis_version', 'uptime_in_seconds', 'used_memory', 'maxmemory',
                                        'connected_clients', 'blocked_clients')})
    total = info['keyspace_hits'] + info['keyspace_misses']
    result['hit'] = 100 * info['keyspace_hits'] / total if total else None
    result['keys'] = sum(v['keys'] for k, v in info.items() if k.startswith('db') and k[2:].isdigit())
    return result


def bucket(inventory):
    from app.config import settings
    from minio import Minio
    from urllib3 import PoolManager, Timeout

    client = Minio(settings.minio_endpoint, access_key=settings.minio_access_key,
                   secret_key=settings.minio_secret_key, region=settings.minio_region,
                   secure=settings.minio_secure, http_client=PoolManager(
                       timeout=Timeout(connect=2, read=10 if inventory else 3), retries=False))
    name = settings.minio_bucket
    start = time.monotonic()
    result = dict(bucket=name, accessible=client.bucket_exists(name), ms=round(1000 * (time.monotonic() - start), 1))
    if inventory and result['accessible']:
        count = size = 0
        for obj in client.list_objects(name, recursive=True):
            count += 1
            size += obj.size
            if time.monotonic() - start > 180:
                raise TimeoutError('inventory timeout')
        result.update(objects=count, size=size, at=int(time.time()))
    return result


if __name__ == '__main__':
    # Only return whitelisted aggregates. Exceptions may contain connection details.
    mode = sys.argv[1]
    if mode in ('mysql', 'crawler'):
        data = mysql(mode == 'crawler')
    elif mode == 'redis':
        data = redis_metrics()
    elif mode in ('bucket', 'inventory'):
        data = bucket(mode == 'inventory')
    else:
        raise ValueError('unsupported probe')
    print(json.dumps(data))
