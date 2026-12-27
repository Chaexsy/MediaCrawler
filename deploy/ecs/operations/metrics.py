"""Host metrics, production service checks and deployment summaries for Birdie."""

import fcntl
import hashlib
import json
import logging
import os
import platform
import re
import socket
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import ProxyHandler, build_opener
from zoneinfo import ZoneInfo

BEIJING = ZoneInfo('Asia/Shanghai')
GIB = 1024 ** 3
DATA = Path('/srv/birdieminio')
ARCHIVE = Path.home() / '.local/state/birdie-archive'
API = Path('/opt/birdie-return-home')
CRAWLER = Path.home() / 'birdie-return-home-crawler'
PROBE = Path(__file__).with_name('probe.py').read_bytes()
SERVICES = {
    'api': ('业务系统', '业务 API', 'birdie-api'),
    'sync': ('业务系统', '线索同步', 'birdie-network-lead-sync'),
    'material': ('业务系统', '素材处理', 'birdie-material-worker'),
    'reminder': ('业务系统', '提醒服务', 'birdie-reminder-worker'),
    'crawler': ('采集系统', '采集 API', 'birdie-return-home-crawler-api-1'),
    'scheduler': ('采集系统', '调度器', 'birdie-return-home-crawler-scheduler-1'),
    'worker1': ('采集系统', '采集 Worker 1', 'birdie-return-home-crawler-worker-1'),
    'worker2': ('采集系统', '采集 Worker 2', 'birdie-return-home-crawler-worker-2'),
    'watch': ('采集系统', '治理监控', 'birdie-return-home-crawler-governance-watch-1'),
    'mysql': ('基础设施', 'MySQL', 'birdie-mysql'),
    'redis': ('基础设施', 'Redis', 'birdie-redis'),
    'minio': ('基础设施', 'MinIO', 'birdie-minio'),
    'nginx': ('基础设施', 'Nginx', 'mediacrawler-nginx'),
}
ENDPOINTS = {
    'api': 'http://127.0.0.1:8787/api/health',
    'crawler': 'http://127.0.0.1:8790/api/health',
    'minio': 'http://127.0.0.1:9000/minio/health/ready',
    'nginx': 'http://10.101.2.39:8791/',
}


def optional(key, fn, *args):
    try:
        return fn(*args)
    except Exception as exc:
        logging.warning('%s unavailable (%s)', key, type(exc).__name__)
        return None


def probe(mode, service):
    result = subprocess.run(['docker', 'exec', '-i', SERVICES[service][2], 'python', '-', mode],
                            input=PROBE, capture_output=True, check=True,
                            timeout=200 if mode == 'inventory' else 7)
    return json.loads(result.stdout)


def http_check(key):
    start = time.monotonic()
    try:
        with build_opener(ProxyHandler({})).open(ENDPOINTS[key], timeout=4) as res:
            code = res.status
            if key in ('api', 'crawler'):
                data = json.load(res)
                ok = data.get('ok') is True if key == 'api' else data.get('status') == 'ok'
                if not ok:
                    code = 503
    except HTTPError as exc:
        code = exc.code
    return dict(code=code, ms=round((time.monotonic() - start) * 1000, 1))


def containers():
    fields = ('{{.Name}} {{.Id}} {{.Config.Image}} {{.State.Status}} {{.State.StartedAt}} '
              '{{.RestartCount}} {{with index .State "Health"}}{{.Status}}{{else}}none{{end}}')
    names = [v[2] for v in SERVICES.values()]
    # Docker still returns the other records when one of the requested containers is missing.
    result = subprocess.run(['docker', 'inspect', '--type', 'container', '-f', fields, *names],
                            text=True, capture_output=True, timeout=4)
    if result.returncode and not result.stdout:
        raise RuntimeError('Docker unavailable')
    records = {}
    for line in result.stdout.splitlines():
        name, cid, image, status, started, restarts, health = line.split()
        if name[1:] not in names or not re.fullmatch('[a-f0-9]{64}', cid):
            continue
        records[name[1:]] = dict(cid=cid, image=image, state=status, started=started,
                                 restarts=int(restarts), docker=health)
    return records


def process_usage(cid):
    folder = Path('/sys/fs/cgroup/system.slice') / f'docker-{cid}.scope'
    cpu = int((folder / 'cpu.stat').read_text().splitlines()[0].split()[1])
    memory = int((folder / 'memory.current').read_text())
    stats = dict(line.split() for line in (folder / 'memory.stat').read_text().splitlines())
    return cpu, max(0, memory - int(stats.get('inactive_file', 0)))


def counters(records):
    cpu = list(map(int, Path('/proc/stat').read_text().splitlines()[0].split()[1:9]))
    rx = tx = read = write = 0
    for line in Path('/proc/net/dev').read_text().splitlines()[2:]:
        iface, _, raw = line.partition(':')
        if (Path('/sys/class/net') / iface.strip() / 'device').exists():
            fields = raw.split()
            rx += int(fields[0])
            tx += int(fields[8])
    for line in Path('/proc/diskstats').read_text().splitlines():
        fields = line.split()
        if fields[2] in ('sda', 'sdb'):
            read += int(fields[5]) * 512
            write += int(fields[9]) * 512
    usage = {name: optional(name, process_usage, row['cid']) for name, row in records.items()
             if row['state'] == 'running'}
    return time.monotonic(), sum(cpu), cpu[3] + cpu[4], dict(rx=rx, tx=tx, read=read, write=write), usage


def resource_rates(records):
    start, total, idle, initial, previous = counters(records)
    time.sleep(0.8)
    end, total_now, idle_now, final, current = counters(records)
    seconds = end - start
    rates = {key: max(0, round((value - initial[key]) / seconds)) for key, value in final.items()}
    rates['cpu'] = 100 * (1 - (idle_now - idle) / max(1, total_now - total))
    for name, value in current.items():
        if previous[name] and value:
            records[name]['cpu'] = max(0, (value[0] - previous[name][0]) / seconds / 10000)
            records[name]['memory'] = value[1]
    return rates


def host():
    info = {k.rstrip(':'): int(v) * 1024 for k, v, *_ in
            (line.split() for line in Path('/proc/meminfo').read_text().splitlines())}
    used = info['MemTotal'] - info['MemAvailable']
    return dict(name=socket.gethostname(), os=platform.freedesktop_os_release()['PRETTY_NAME'],
                cores=os.cpu_count(), uptime=int(float(Path('/proc/uptime').read_text().split()[0])),
                load=os.getloadavg(), total=info['MemTotal'], used=used, free=info['MemAvailable'],
                memory=100 * used / info['MemTotal'], swap=info['SwapTotal'],
                swap_used=info['SwapTotal'] - info['SwapFree'])


def disk(path):
    if path == DATA:
        uuid = subprocess.check_output(['findmnt', '-nro', 'UUID', '-M', path], timeout=3, text=True).strip()
        if not uuid or uuid != (ARCHIVE / 'volume.uuid').read_text().strip():
            raise RuntimeError('Missing data mount')
    line = subprocess.check_output(['df', '-B1', '--output=source,fstype,size,used,avail,pcent', path],
                                   text=True, timeout=3).splitlines()[-1]
    device, fs, total, used, free, percent = line.split()
    return dict(device=device, fs=fs, total=int(total), used=int(used), free=int(free), percent=int(percent[:-1]))


def space_breakdown():
    disk(DATA)
    paths = [DATA / 'birdie-release-archive', DATA / 'birdie-crawler-staging']
    sizes = subprocess.check_output(['du', '-x', '-s', '-B1', *paths], text=True, timeout=8)
    archive, staging = [int(line.split()[0]) for line in sizes.splitlines()]
    return dict(archive=archive, staging=staging)


def release(root):
    current = (root / 'current').resolve(strict=True)
    if current.parent != root / 'releases':
        raise ValueError('Unexpected release path')

    def read(name):
        f = current / name
        return f.read_text().strip() if f.is_file() else None

    manifest = json.loads(read('release-manifest.json') or '{}')
    previous = read('previous-release.txt') or manifest.get('previous_release')
    rollback = read('rollback-release.txt') or manifest.get('rollback_release') or previous
    return dict(version=current.name, activated=read('activated-at.txt') or manifest.get('activated_at'),
                previous=Path(previous).name if previous else None, rollback=Path(rollback).name if rollback else None)


def backup(root):
    pattern = 'birdie*.sql.gz' if root == API else 'media_crawler*.sql.gz'
    latest = max((root / 'backups').glob(pattern), key=lambda f: f.stat().st_mtime, default=None)
    if not latest or latest.is_symlink():
        return None
    info = latest.stat()
    result = dict(at=int(info.st_mtime), size=info.st_size, valid=None)
    checksum = latest.with_name(latest.name + '.sha256')
    if checksum.is_file() and not checksum.is_symlink():
        digest = hashlib.sha256()
        with latest.open('rb') as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b''):
                digest.update(chunk)
        result['valid'] = digest.hexdigest() == checksum.read_text().split()[0]
    return result


def archive_status():
    now = datetime.now(BEIJING)
    due = now.replace(hour=3, minute=25, second=0, microsecond=0)
    if due <= now:
        due += timedelta(days=1)
    latest = max(ARCHIVE.glob('20*/complete.json'), default=None)
    result = {'next': due.isoformat()}
    if latest:
        obj = json.loads(latest.read_bytes())
        result.update(batch=latest.parent.name, completed=obj['completed_at'], items=obj['items'],
                      freed=obj['after']['system'] - obj['before']['system'])
    last = ARCHIVE / 'last-run.json'
    if last.is_file():
        run = json.loads(last.read_bytes())
        result.update(status=run['status'], at=run['at'])
        if run['status'] == 'running':
            with (ARCHIVE / 'archive.lock').open() as stream:
                try:
                    fcntl.flock(stream, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    result['status'] = 'failed'
                except BlockingIOError:
                    pass
    return result


def service_rows(records, checks, crawler, databases, redis, bucket):
    rows = []
    for key, (group, label, name) in SERVICES.items():
        row = dict(key=key, group=group, name=label, state='missing' if records is not None else 'unknown')
        row.update((records or {}).get(name, {}))
        cid = row.pop('cid', '')
        issues = []
        if row['state'] != 'running':
            issues.append('容器状态无法读取' if records is None else '容器未运行')
        elif row['docker'] not in ('healthy', 'none'):
            issues.append('容器健康检查未通过')
        if key in ENDPOINTS:
            check = checks[key] or {}
            row.update(check)
            if check.get('code') != 200:
                issues.append('HTTP ' + str(check['code']) if check else '入口连接失败或超时')
        if key in ('scheduler', 'worker1', 'worker2') and crawler:
            instance = ('scheduler-' if key == 'scheduler' else '') + cid[:12]
            row['beat'] = crawler['beats'].get(instance)
            if row['beat'] is None or row['beat'] > 25:
                issues.append('任务心跳超过 25 秒或缺失')
        if key == 'mysql' and not databases:
            issues.append('数据库查询失败')
        if key == 'redis' and not redis:
            issues.append('Redis 指标不可用')
        if key == 'minio' and not (bucket or {}).get('accessible'):
            issues.append('存储桶访问失败')
        row.update(ok=not issues, reason='，'.join(issues))
        rows.append(row)
    return rows


def collect():
    records = optional('docker', containers)
    # The workers already use the same client libraries and application access grants.
    # A stopped API should not take independent database and storage checks down with it.
    running = {key for key, (_, _, name) in SERVICES.items()
               if (records or {}).get(name, {}).get('state') == 'running'}
    business_reader = 'api' if 'api' in running else 'material'
    crawler_reader = 'crawler' if 'crawler' in running else 'scheduler'
    # Measure before the short-lived application probes start to avoid counting their startup load.
    rates = optional('rates', resource_rates, records or {})
    jobs = {key: (http_check, key) for key in ENDPOINTS}
    jobs.update(host=(host,), system=(disk, Path('/')),
                data=(disk, DATA), breakdown=(space_breakdown,), business=(probe, 'mysql', business_reader),
                collection=(probe, 'crawler', crawler_reader), cache=(probe, 'redis', business_reader),
                bucket=(probe, 'bucket', business_reader), archive=(archive_status,),
                api_release=(release, API), crawler_release=(release, CRAWLER),
                api_backup=(backup, API), crawler_backup=(backup, CRAWLER))
    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = {key: pool.submit(optional, key, *job) for key, job in jobs.items()}
        results = {key: future.result() for key, future in futures.items()}
    business, crawler = results['business'], results['collection']
    schemas = [db['schema'] for db in (business, crawler) if db]
    mysql = {k: v for k, v in (business or crawler or {}).items() if k not in ('schema', 'beats', 'storage')}
    rows = service_rows(records, results, crawler, schemas, results['cache'], results['bucket'])
    return dict(at=int(time.time()), host={**(results['host'] or {}), **(rates or {})},
                system=results['system'], data=results['data'], breakdown=results['breakdown'], services=rows,
                mysql=mysql, schemas=schemas, redis=results['cache'], bucket=results['bucket'],
                storage=(crawler or {}).get('storage', {}), archive=results['archive'],
                releases={k: results[k + '_release'] for k in ('api', 'crawler')},
                backups={k: results[k + '_backup'] for k in ('api', 'crawler')})
