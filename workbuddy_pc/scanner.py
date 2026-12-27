"""Read stable daily snapshots. The input tree is never used for scratch files."""
import csv
import hashlib
import io
import json
from contextlib import closing, contextmanager
from pathlib import Path
import re
import sqlite3
import stat
import subprocess
import time
from datetime import date, datetime, timedelta, timezone

from PIL import Image

from . import DIRECTORIES

ROOT = Path(r'F:\ai docs\Birdie Info By Workbuddy')
CHINA = timezone(timedelta(hours=8))
LISTS = ('图片本地路径', '原始图片URL列表', '话题标签', '命中关键词')
IMAGES = {'.jpg', '.jpeg', '.png', '.webp', '.gif', '.avif'}
VIDEOS = {'.mp4', '.mov', '.webm', '.m4v', '.mkv', '.avi'}
CHUNK = 1024 * 1024


def strings(value):
    if isinstance(value, str):
        value = re.split('[；;\r\n]', value)
    if not isinstance(value, list):
        return []
    return [s.strip() for s in value if isinstance(s, str) and s.strip()]


def parse_file(path):
    text = path.read_text(encoding='utf-8-sig')
    if path.suffix == '.json':
        rows = json.loads(text)
    else:
        rows = list(csv.DictReader(io.StringIO(text, newline='')))
        for row in rows:
            for key in LISTS:
                row[key] = strings(row.get(key))
    if not isinstance(rows, list):
        raise ValueError('线索文件格式错误')
    return rows


def local(path):
    info = path.lstat()
    return not stat.S_ISLNK(info.st_mode) and not getattr(info, 'st_file_attributes', 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT


def snapshot(directory):
    files = [directory / 'clues.json', directory / 'clues.csv']
    for name, extensions in [('images', IMAGES), ('videos', VIDEOS)]:
        folder = directory / name
        if folder.is_dir() and local(folder):
            files.extend(f for f in sorted(folder.iterdir()) if f.suffix.lower() in extensions)
    metadata = {}
    for f in files:
        if f.is_file() and local(f):
            info = f.stat()
            metadata[f.relative_to(directory).as_posix()] = (info.st_size, info.st_mtime_ns)
    return metadata


def first_frame(video, output):
    if not output.exists():
        data = subprocess.run(['ffmpeg', '-nostdin', '-v', 'error', '-protocol_whitelist', 'file,pipe',
                               '-i', str(video), '-frames:v', '1', '-f', 'image2pipe', '-vcodec', 'png', 'pipe:1'],
                              check=True, timeout=45, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0)).stdout
        if not data:
            raise ValueError('视频缺少可读取画面')
        tmp = output.with_suffix('.tmp')
        tmp.write_bytes(data)
        tmp.replace(output)
    return output


def describe(path, role):
    info = path.stat()
    if info.st_size == 0:
        raise ValueError('空媒体文件')
    ext = path.suffix.lower()[1:]
    if role != 'video':
        if info.st_size > 32 * 1024 * 1024:
            raise ValueError('图片过大')
        with Image.open(path) as image:
            image.verify()
            ext = image.format.lower().replace('jpeg', 'jpg')
        if '.' + ext not in IMAGES:
            raise ValueError('图片格式不支持')
    with path.open('rb') as fp:
        digest = hashlib.file_digest(fp, 'sha256').hexdigest()
    return dict(sha256=digest, role=role, size=info.st_size, ext=ext)


class Scan:
    def __init__(self, directory, root=ROOT):
        self.state = directory
        self.root = root
        self.files = {}
        self.entries = []
        self.errors = []
        self.days = []
        self.pending_media = []
        self.current = ''
        with self.connect() as db:
            db.executescript('''
                CREATE TABLE IF NOT EXISTS days (folder TEXT PRIMARY KEY, fingerprint TEXT, pending INTEGER);
                CREATE TABLE IF NOT EXISTS pending_media (folder TEXT, clue TEXT, PRIMARY KEY(folder, clue));
                CREATE TABLE IF NOT EXISTS receipts (batch TEXT PRIMARY KEY, completed TEXT, total INTEGER);
            ''')

    @contextmanager
    def connect(self):
        with closing(sqlite3.connect(self.state / 'sync.sqlite')) as db, db:
            yield db

    def directories(self):
        return {k: (self.root / v).is_dir() and local(self.root / v) for k, v in DIRECTORIES.items()}

    def scan(self, start=None, end=None, *, settle=10):
        today = datetime.now(CHINA).date()
        with self.connect() as db:
            known = dict(db.execute('SELECT folder, fingerprint FROM days'))
        planned = []
        for platform, present in self.directories().items():
            if not present:
                self.errors.append(f'{platform} 目录不可用')
                continue
            for folder in sorted((self.root / DIRECTORIES[platform]).iterdir()):
                if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', folder.name) or not local(folder) or not folder.is_dir():
                    continue
                try:
                    day = date.fromisoformat(folder.name)
                except ValueError:
                    continue
                if day > today or start and not start <= folder.name <= end:
                    continue
                key = f'{platform}/{folder.name}'
                try:
                    # A previously completed day can change while the PC is asleep, including late media.
                    original = snapshot(folder)
                    fingerprint = hashlib.sha256(json.dumps(original).encode()).hexdigest()
                    if not start and day < today - timedelta(days=1) and known.get(key) == fingerprint:
                        continue
                    planned.append((platform, folder, key, original, fingerprint))
                except OSError:
                    self.errors.append(f'{key} 无法读取目录')
        if planned:
            time.sleep(settle)
        for platform, folder, key, original, fingerprint in planned:
            self.current = key
            try:
                if original != snapshot(folder):
                    self.errors.append(f'{key} 文件仍在写入，稍后重试')
                    continue
                self.read_day(platform, folder, key, original, fingerprint)
            except (ValueError, csv.Error, OSError):
                self.errors.append(f'{key} 数据文件不可读，稍后重试')
        self.current = ''

    def read_day(self, platform, folder, key, original, fingerprint):
        rows = None
        for name in ('clues.json', 'clues.csv'):
            if name not in original:
                continue
            try:
                rows = parse_file(folder / name)
                break
            except (ValueError, csv.Error):
                self.errors.append(f'{key} {name} 解析失败')
        if rows is None:
            raise ValueError('缺少有效数据')
        pending = []
        items = []
        for index, row in enumerate(rows, 1):
            if not isinstance(row, dict):
                row = {'无法解析的记录': row}
            media = []
            try:
                missing = self.attach(folder, original, row, media)
            except (OSError, ValueError, subprocess.SubprocessError, Image.DecompressionBombError):
                missing = True
                self.errors.append(f'{key} 第 {index} 条媒体处理失败')
            if missing:
                pending.append((key, str(row.get('clue_id') or index)))
            items.append(dict(platform=platform, day=folder.name, raw=row, media=media, missing=missing))
        if original != snapshot(folder):
            raise ValueError('文件已变化')
        self.entries.extend(items)
        self.days.append((key, fingerprint, len(pending)))
        self.pending_media.extend(pending)

    def attach(self, folder, files, row, media):
        def candidates(field, subdir):
            prefix = subdir + '/'
            refs = [s.replace('\\', '/') for s in strings(row.get(field))]
            selected = [s for s in refs if s in files and s.startswith(prefix)]
            clue = str(row.get('clue_id') or '')
            if clue:
                selected.extend(s for s in files if s not in selected and s.startswith(prefix) and
                                (Path(s).stem == clue or Path(s).stem.startswith(clue + '_')))
            return selected

        def add(path, role):
            info = describe(path, role)
            self.files[info['sha256']] = path
            if info not in media:
                media.append(info)
            return info

        images = candidates('图片本地路径', 'images')
        videos = candidates('视频本地路径', 'videos')
        if row.get('内容类型') == '视频' or videos:
            video = add(folder / videos[0], 'video') if videos else None
            if images:
                frame = next((s for s in images if re.search(r'首帧|first[_-]?frame', s, re.I)), None)
                add(folder / (frame or images[0]), 'frame' if frame else 'cover')
            elif video:
                output = self.state / (video['sha256'] + '.png')
                add(first_frame(folder / videos[0], output), 'frame')
            return not video
        for name in images:
            add(folder / name, 'image')
        return len(images) < max(1, len(strings(row.get('图片本地路径'))), len(strings(row.get('原始图片URL列表'))))

    def read(self, digest, offset):
        path = self.files[digest]
        if not local(path) or path.resolve() != path.absolute() or offset < 0:
            raise ValueError('无效文件')
        with path.open('rb') as fp:
            fp.seek(offset)
            return fp.read(CHUNK)

    def commit(self, batch):
        with self.connect() as db:
            db.executemany('DELETE FROM pending_media WHERE folder=?', [(day[0],) for day in self.days])
            db.executemany('INSERT OR IGNORE INTO pending_media VALUES (?,?)', self.pending_media)
            db.executemany('INSERT OR REPLACE INTO days VALUES (?,?,?)', self.days)
            db.execute('INSERT OR REPLACE INTO receipts VALUES (?,?,?)',
                       (batch, datetime.now(CHINA).isoformat(), len(self.entries)))
