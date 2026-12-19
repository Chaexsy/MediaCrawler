"""Incremental snapshots of immutable, date-partitioned raw responses. Uses only the standard library."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tarfile
import tempfile
from datetime import datetime, timezone


def digest(path):
    checksum = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(block)
    return checksum.hexdigest()


def file_key(path):
    info = path.stat()
    return [info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def safe_file(root, name):
    if not re.fullmatch(r"[A-Za-z0-9_-]+/\d{4}/\d{2}/\d{2}/[A-Za-z0-9_-]+\.raw", name):
        raise ValueError("Invalid archive key")
    path = root / name
    if path.resolve() != path:
        raise ValueError("Archive path contains a link")
    return path


def write_atomic(target, write):
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as temp:
        path = Path(temp.name)
        try:
            write(temp)
            temp.flush()
            os.fsync(temp.fileno())
            temp.close()
            os.replace(path, target)
            if os.name == "posix":
                fd = os.open(target.parent, os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
        finally:
            temp.close()
            path.unlink(missing_ok=True)


def copy_checked(source, target, checksum):
    def write(output):
        with source.open("rb") as stream:
            shutil.copyfileobj(stream, output, 1024 * 1024)
    write_atomic(target, write)
    if digest(target) != checksum:
        raise ValueError("Backup copy checksum mismatch")


def read_manifest(path):
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != path.stem:
        raise ValueError("Backup manifest checksum mismatch")
    manifest = json.loads(data)
    if manifest.get("format") != 1:
        raise ValueError("Unsupported backup format")
    return manifest


def snapshot(source, store, *, indexed=None, checkpoints=None):
    source, store = source.resolve(strict=True), store.resolve()
    if not source.is_dir() or source in (store, *store.parents) or store in source.parents:
        raise ValueError("Separate raw and backup directories are required")
    pointer = store / "latest"
    previous = {}
    if pointer.exists():
        name = pointer.read_text().strip()
        if not re.fullmatch(r"[a-f0-9]{64}\.json", name):
            raise ValueError("Invalid snapshot reference")
        previous = read_manifest(store / name)["files"]
    files, copied = {}, 0
    for path in source.rglob("*.raw"):
        name = path.relative_to(source).as_posix()
        path = safe_file(source, name)
        target = safe_file(store / "objects", name)
        old = previous.get(name)
        stamp = file_key(path)
        if old and old["source"] == stamp and target.exists() and old["backup"] == file_key(target):
            files[name] = old
            continue
        checksum = digest(path)
        if old and old["sha256"] != checksum:
            raise ValueError("Immutable source changed")
        if target.exists():
            if digest(target) != checksum:
                raise ValueError("Existing backup checksum mismatch")
        else:
            copy_checked(path, target, checksum)
            copied += 1
        if stamp != file_key(path):
            raise ValueError("Source changed during copy")
        files[name] = dict(source=stamp, backup=file_key(target), sha256=checksum)
    if previous.keys() - files.keys():
        raise ValueError("Previously retained response is missing")
    index_count = None
    if indexed is not None:
        index_count = 0
        for name in indexed:
            if name.strip() not in files:
                raise ValueError("Database index points to a missing response")
            index_count += 1
    manifest = dict(format=1, created_at=datetime.now(timezone.utc).isoformat(), files=files,
                    indexed=index_count, checkpoints=checkpoints or {})
    data = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    path = store / (hashlib.sha256(data).hexdigest() + ".json")
    write_atomic(path, lambda output: output.write(data))
    read_manifest(path)
    write_atomic(pointer, lambda output: output.write(path.name.encode()))
    print(f"Snapshot contains {len(files)} responses, copied {copied}", file=sys.stderr)
    return path


def read_legacy(path, destination):
    if digest(path) != Path(str(path) + ".sha256").read_text().split()[0]:
        raise ValueError("Legacy archive checksum mismatch")
    with tarfile.open(path, "r:gz") as archive:
        for member in archive:
            if member.isdir():
                continue
            if not member.isfile() or not member.name.startswith("raw_responses/"):
                raise ValueError("Unexpected legacy archive member")
            name = member.name[len("raw_responses/"):]
            if name.endswith(".partial"):
                continue
            target = safe_file(destination or path.parent, name)
            if destination:
                with archive.extractfile(member) as stream:
                    write_atomic(target, lambda output: shutil.copyfileobj(stream, output))


def restore(path, destination=None):
    path = path.resolve(strict=True)
    if destination is not None:
        destination = destination.absolute()
        if destination.exists() or destination.is_symlink():
            raise FileExistsError("Restore requires a new directory")
        destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent if destination else None) as temp:
        staging = Path(temp).resolve() / "raw_responses" if destination else None
        if staging:
            staging.mkdir(mode=0o700)
        if path.name.endswith(".tar.gz"):
            read_legacy(path, staging)
        else:
            for name, item in read_manifest(path)["files"].items():
                source = safe_file(path.parent / "objects", name)
                if digest(source) != item["sha256"]:
                    raise ValueError("Backup checksum mismatch")
                if staging:
                    copy_checked(source, safe_file(staging, name), item["sha256"])
        if staging:
            staging.rename(destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    save = commands.add_parser("snapshot")
    save.add_argument("source", type=Path)
    save.add_argument("store", type=Path)
    save.add_argument("--index-stdin", action="store_true")
    save.add_argument("--checkpoint", type=Path, action="append", default=[])
    for action in ("verify", "restore"):
        cmd = commands.add_parser(action)
        cmd.add_argument("manifest", type=Path)
        if action == "restore":
            cmd.add_argument("destination", type=Path)
    args = parser.parse_args()
    if args.action == "snapshot":
        # activate.sh has just verified these sidecars against the stopped database and profile backups.
        points = {p.name: Path(str(p) + ".sha256").read_text().split()[0] for p in args.checkpoint}
        print(snapshot(args.source, args.store, indexed=sys.stdin if args.index_stdin else None, checkpoints=points))
    else:
        restore(args.manifest, getattr(args, "destination", None))
