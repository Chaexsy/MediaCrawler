"""Archive historical API and crawler releases on the shared Birdie Linux host."""

import argparse
import csv
import fcntl
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import stat
import subprocess
import time
from contextlib import ExitStack, contextmanager
from datetime import datetime
from pathlib import Path


ROOTS = {
    "api": Path("/opt/birdie-return-home"),
    "crawler": Path("/home/brand/birdie-return-home-crawler"),
}
STATE = Path("/home/brand/.local/state/birdie-archive")
STORE = Path("/srv/birdieminio/birdie-release-archive")
RESERVE = 12 * 1024**3
NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,190}")


def timestamp(seconds=None):
    instant = datetime.fromtimestamp(time.time() if seconds is None else seconds)
    return instant.astimezone().isoformat(timespec="seconds")


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def sync_dir(path):
    fd = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def save(batch, name, data):
    if not isinstance(data, bytes):
        data = (json.dumps(data, ensure_ascii=False, indent=2) + "\n").encode()
    for folder in (STATE / batch, STORE / batch):
        with (folder / name).open("xb") as output:
            output.write(data)
            output.flush()
            os.fsync(output.fileno())
        sync_dir(folder)


def check_storage(*, writing=True):
    uuid = subprocess.check_output(["findmnt", "-nro", "UUID", "-M", STORE.parent], text=True).strip()
    require(uuid and uuid == (STATE / "volume.uuid").read_text().strip(), "Unexpected archive volume")
    for path in (STATE, STORE):
        info = path.stat()
        require(path.resolve() == path and info.st_uid == os.getuid() and stat.S_IMODE(info.st_mode) == 0o700,
                f"Unsafe archive directory: {path}")
    require(STORE.stat().st_dev == STORE.parent.stat().st_dev != STATE.stat().st_dev, "Storage mismatch")
    if writing:
        require(shutil.disk_usage(STORE).free > RESERVE, "Archive disk reserve reached")


@contextmanager
def lock(path):
    with path.open("a") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def docker_paths():
    # Include stopped containers, Compose locations and bind mounts. Do not read container environments.
    ids = subprocess.check_output(["docker", "ps", "-aq"], text=True).split()
    require(ids, "Container list unavailable")
    fields = ('{{index .Config.Labels "com.docker.compose.project.working_dir"}} '
              '{{index .Config.Labels "com.docker.compose.project.config_files"}} '
              '{{index .Config.Labels "com.docker.compose.project.environment_file"}} '
              '{{range .Mounts}}{{.Source}} {{end}}')
    refs = subprocess.check_output(["docker", "inspect", "-f", fields, *ids], text=True)
    for root in ROOTS.values():
        require(str(root) in refs, f"Missing deployment references: {root}")
    return refs


def reference(file, parent):
    if file.is_file() and not file.is_symlink() and file.stat().st_size < 1024:
        value = Path(file.read_text().strip())
        if value.is_relative_to(parent) and value != parent and ".." not in value.parts:
            return str(value)
    return ""


def select():
    refs = docker_paths()
    mounts = [line.split()[4] for line in Path("/proc/self/mountinfo").read_text().splitlines()]
    now = time.time()
    candidates = []
    protected = {}
    for app, root in ROOTS.items():
        releases, backups = root / "releases", root / "backups"
        for folder in (releases, backups):
            require(folder.resolve() == folder and folder.stat().st_dev == STATE.stat().st_dev,
                    f"Unexpected source directory: {folder}")
            require(not any(m == str(folder) or m.startswith(f"{folder}/") for m in mounts),
                    f"Mount inside deployment history: {folder}")
        current = (root / "current").resolve(strict=True)
        require(current.parent == releases and current.is_dir(), f"Unexpected current: {current}")
        versions = list(releases.iterdir())
        folders = [p for p in versions if not p.is_symlink() and p.is_dir()]
        newest = sorted(folders, key=lambda path: path.stat().st_mtime_ns, reverse=True)[:3]
        keep = {current, *newest, backups / "raw-store"}
        for name in ("previous-release.txt", "rollback-release.txt"):
            previous = reference(current / name, releases)
            if previous:
                keep.add(Path(previous))
        files = list(backups.iterdir())
        for path in versions + files:
            info = path.lstat()
            age = now - max(info.st_mtime, info.st_ctime)
            # A deployment may already be uploading files before it takes deploy.lock.
            if (str(path) in refs or path.is_symlink() or not NAME.fullmatch(path.name)
                    or age < (7 * 86400 if path.parent == backups else 3600)):
                keep.add(path)
        for folder in files:
            if folder not in keep and folder.is_dir():
                for child in folder.rglob("*"):
                    info = child.lstat()
                    if now - max(info.st_mtime, info.st_ctime) < 7 * 86400:
                        keep.add(folder)
                        break
        for release in folders:
            if release in keep:
                for file in release.glob("*-backup.txt"):
                    ref = reference(file, backups)
                    if ref:
                        keep.add(backups / Path(ref).relative_to(backups).parts[0])
        for file in files:
            if file.suffix == ".sha256" and (file in keep or file.with_suffix("") in keep):
                keep.update([file, file.with_suffix("")])
        protected[app] = dict(current=str(current), retained=sorted(str(p) for p in keep if p.exists()))
        candidates.extend((app, p) for p in sorted(versions + files) if p not in keep)
    return candidates, protected


def fingerprint(source):
    # A rename changes the top-level ctime. All file bytes are also compared by GNU tar --verify.
    digest = hashlib.sha256()
    size = count = 0
    stack = [source]
    device = STATE.stat().st_dev
    while stack:
        path = stack.pop()
        info = path.lstat()
        require(info.st_dev == device, f"Nested mount: {path}")
        attrs = (str(path.relative_to(source)), info.st_ino, info.st_mode, info.st_uid, info.st_gid,
                 info.st_size, info.st_mtime_ns, info.st_ctime_ns if path != source else 0)
        digest.update(repr(attrs).encode())
        if stat.S_ISDIR(info.st_mode):
            require(not os.path.ismount(path), f"Nested mount: {path}")
            stack.extend(sorted(path.iterdir()))
        elif stat.S_ISREG(info.st_mode):
            size += info.st_size
            count += 1
        else:
            require(stat.S_ISLNK(info.st_mode) and path != source, f"Special file: {path}")
            digest.update(os.fsencode(os.readlink(path)))
    return dict(fingerprint=digest.hexdigest(), files=count, bytes=size)


def describe(app, source):
    root = ROOTS[app]
    info = source.lstat()
    row = dict(app=app, kind=source.parent.name, name=source.name, source=str(source),
               modified=timestamp(info.st_mtime), ctime_ns=info.st_ctime_ns, **fingerprint(source))
    if source.parent.name == "releases" and source.is_dir():
        row["previous"] = reference(source / "previous-release.txt", root / "releases")
        row["rollback"] = reference(source / "rollback-release.txt", root / "releases")
        row["backups"] = [ref for file in sorted(source.glob("*-backup.txt"))
                          if (ref := reference(file, root / "backups"))]
        image = source / ("api-image-id.txt" if app == "api" else "image-id.txt")
        if image.is_file() and not image.is_symlink() and image.stat().st_size < 100:
            value = image.read_text().strip()
            if re.fullmatch(r"sha256:[0-9a-f]{64}", value):
                row["image"] = value
    return row


def pack(row, batch):
    source = Path(row["source"])
    target = STORE / batch / row["app"] / row["kind"] / (source.name + ".tar")
    target.parent.mkdir(parents=True, exist_ok=True)
    require(shutil.disk_usage(STORE).free > RESERVE + row["bytes"] + 1024**3, "Insufficient space")
    if source.is_file():
        row["original_sha256"] = sha256(source)
        sidecar = source.with_name(source.name + ".sha256")
        if sidecar.is_file() and not sidecar.is_symlink():
            require(sidecar.read_text().split()[0] == row["original_sha256"], f"Bad checksum: {source}")
        if source.name.endswith(".sql.gz"):
            with gzip.open(source) as content:
                if not content.read(1):
                    row["note"] = "源 SQL 解压后为 0 字节，仅供追溯"
    partial = target.with_suffix(".part")
    subprocess.run(["tar", "--create", "--verify", "--format=posix", "--numeric-owner", "--acls",
                    "--xattrs", "--one-file-system", "--file", partial, "--", source.name],
                   cwd=source.parent, check=True)
    with partial.open("rb") as stream:
        os.fsync(stream.fileno())
    partial.rename(target)
    sync_dir(target.parent)
    row.update(archive=str(target), archive_bytes=target.stat().st_size, sha256=sha256(target),
               verified_at=timestamp())


def catalogue(rows):
    fields = {"app": "系统", "kind": "类型", "name": "版本或备份名", "modified": "原修改时间",
              "source": "原路径", "archive": "归档路径", "files": "文件数", "bytes": "原文件字节数",
              "archive_bytes": "归档字节数", "sha256": "归档 SHA-256", "original_sha256": "原单文件 SHA-256",
              "verified_at": "归档校验时间", "previous": "上一版本", "rollback": "回滚目标", "image": "镜像 ID",
              "backups": "关联备份原路径", "note": "备注"}
    stream = io.StringIO()
    writer = csv.writer(stream)
    writer.writerow(fields.values())
    for row in rows:
        item = dict(row, backups=" | ".join(row.get("backups", [])))
        writer.writerow([item.get(key, "") for key in fields])
    return stream.getvalue().encode("utf-8-sig")


def stage():
    require(not any(STATE.glob("*/pending")), "Inspect interrupted migration before starting a new batch")
    candidates, kept = select()
    if not candidates:
        print(timestamp(), "No eligible items")
        return None
    batch = datetime.now().strftime("%Y%m%dT%H%M%S")
    print(timestamp(), "Preparing", batch, len(candidates), "items", flush=True)
    rows = [describe(app, source) for app, source in candidates]
    require(shutil.disk_usage(STORE).free > sum(r["bytes"] for r in rows) + RESERVE + 1024**3,
            "Insufficient archive space for batch")
    for folder in (STATE, STORE):
        (folder / batch).mkdir()
        sync_dir(folder)
    plan = dict(batch=batch, created=timestamp(), free_before=free_space(), protected=kept, items=rows)
    save(batch, "plan.json", plan)
    for index, row in enumerate(rows, 1):
        pack(row, batch)
        if index % 10 == 0 or index == len(rows):
            print(timestamp(), "Verified", index, "/", len(rows), flush=True)
    save(batch, "inventory.json", plan)
    save(batch, "inventory.csv", catalogue(rows))
    folder = STORE / batch
    checks = [f"{r['sha256']}  {Path(r['archive']).relative_to(folder)}\n" for r in rows]
    for name in ("plan.json", "inventory.json", "inventory.csv"):
        checks.append(f"{sha256(STATE / batch / name)}  {name}\n")
    save(batch, "SHA256SUMS", "".join(checks).encode())
    for folder in (STORE / batch).iterdir():
        if folder.is_dir():
            sync_dir(folder)
    print(timestamp(), "Staged", batch, flush=True)
    return batch


def free_space():
    return dict(system=shutil.disk_usage(STATE).free, archive=shutil.disk_usage(STORE).free)


def verify(batch):
    require(re.fullmatch(r"\d{8}T\d{6}", batch), "Invalid batch")
    for name in ("plan.json", "inventory.json", "inventory.csv", "SHA256SUMS"):
        require((STATE / batch / name).read_bytes() == (STORE / batch / name).read_bytes(),
                f"Archive catalogue mismatch: {name}")
    subprocess.run(["sha256sum", "--strict", "--quiet", "-c", STATE / batch / "SHA256SUMS"],
                   cwd=STORE / batch, check=True)
    manifest = json.loads((STATE / batch / "inventory.json").read_bytes())
    require(manifest["batch"] == batch and manifest["items"], "Invalid inventory")
    print(timestamp(), "SHA-256 verified", batch, len(manifest["items"]), flush=True)
    return manifest


def finish(batch):
    manifest = verify(batch)
    work = STATE / batch
    require(not (work / "complete.json").exists(), "Already completed")
    pending = work / "pending"
    before = free_space()
    moves = []
    # Keep the deployment locks short. Copying and reading back the archive happen outside them.
    with ExitStack() as locks:
        for root in ROOTS.values():
            locks.enter_context(lock(root / "deploy.lock"))
        candidates, kept = select()
        eligible = set(candidates)
        check_storage()
        require(not pending.exists(), f"Inspect interrupted migration at {pending}")
        for row in manifest["items"]:
            source = Path(row["source"])
            require((row["app"], source) in eligible and source.lstat().st_ctime_ns == row["ctime_ns"],
                    f"No longer eligible: {source}")
            require(fingerprint(source)["fingerprint"] == row["fingerprint"], f"Source changed: {source}")
            staged = pending / row["app"] / source.parent.name / source.name
            moves.append((source, staged, row["fingerprint"]))
        pending.mkdir()
        moved = []
        try:
            for source, staged, _ in moves:
                staged.parent.mkdir(parents=True, exist_ok=True)
                source.rename(staged)
                moved.append((source, staged))
            for source, staged, stamp in moves:
                require(fingerprint(staged)["fingerprint"] == stamp, f"Concurrent write: {source}")
            check_storage()
            save(batch, "moved.json", dict(moved_at=timestamp(), protected=kept, items=len(moves)))
        except BaseException:
            for source, staged in reversed(moved):
                require(not os.path.lexists(source), f"Path reused, recover manually from {staged}")
                staged.rename(source)
            for folder in sorted(pending.glob("*/*")) + sorted(pending.glob("*")):
                folder.rmdir()
            pending.rmdir()
            raise
    require(pending.resolve(strict=True) == pending and pending.parent == work, "Unsafe pending path")
    shutil.rmtree(pending)
    report = dict(batch=batch, completed_at=timestamp(), items=len(moves), before=before,
                  after=free_space(), inventory_sha256=sha256(work / "inventory.json"))
    save(batch, "complete.json", report)
    print(json.dumps(report), flush=True)


def record_run(status, batch=None):
    # Keep a result even when the data volume is offline or there is no batch to create.
    tmp = STATE / "last-run.tmp"
    tmp.write_text(json.dumps(dict(status=status, at=timestamp(), batch=batch)))
    tmp.replace(STATE / "last-run.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["plan", "stage", "verify", "finish", "run"])
    parser.add_argument("batch", nargs="?")
    args = parser.parse_args()
    if (args.action in ("finish", "verify")) != bool(args.batch):
        parser.error("Only verify and finish require a batch ID")
    os.umask(0o077)
    with lock(STATE / "archive.lock"):
        if args.action == "run":
            record_run("running")
            batch = None
            try:
                check_storage()
                batch = stage()
                if batch:
                    finish(batch)
                record_run("success" if batch else "empty", batch)
            except BaseException:
                record_run("failed", batch)
                raise
            return
        check_storage(writing=args.action not in ("plan", "verify"))
        if args.action == "plan":
            items, kept = select()
            print(json.dumps(dict(items=len(items), protected=kept, free=free_space()), ensure_ascii=False))
        elif args.action == "verify":
            verify(args.batch)
        elif args.action == "finish":
            finish(args.batch)
        else:
            stage()


if __name__ == "__main__":
    main()
