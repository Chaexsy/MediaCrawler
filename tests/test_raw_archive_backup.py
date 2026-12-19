"""Recover encrypted bytes and the real SQL index from shared immutable snapshots."""
import tarfile
from pathlib import Path

import pytest
from sqlalchemy import delete

from database import raw_archive
from database.raw_models import RawResponse
from deploy.ecs import raw_backup
from tests.test_task_queue import repo


@pytest.mark.asyncio
async def test_incremental_restore_and_reindex(repo, tmp_path, monkeypatch, capsys):
    source, store = tmp_path / "live", tmp_path / "snapshots"
    monkeypatch.setenv("MEDIACRAWLER_RAW_DIR", str(source))
    first = await raw_archive.capture("xhs", "GET", "https://example.test", b"one")
    before = raw_backup.snapshot(source, store)
    raw_backup.snapshot(source, store)
    assert "copied 0" in capsys.readouterr().err
    second = await raw_archive.capture("dy", "GET", "https://example.test", b"two")
    files = [p.relative_to(source).as_posix() for p in source.rglob("*.raw")]
    manifest = raw_backup.snapshot(source, store, indexed=files, checkpoints={"backup.sql.gz": "qa"})
    assert "copied 1" in capsys.readouterr().err
    assert raw_backup.read_manifest(manifest)["indexed"] == 2
    raw_backup.restore(before, tmp_path / "first")
    assert len(list((tmp_path / "first").rglob("*.raw"))) == 1
    restored = tmp_path / "new" / "raw"
    raw_backup.restore(manifest, restored)
    with pytest.raises(FileExistsError):
        raw_backup.restore(manifest, restored)
    async with repo.sessions.begin() as db:
        await db.execute(delete(RawResponse))
    monkeypatch.setenv("MEDIACRAWLER_RAW_DIR", str(restored))
    assert await raw_archive.rebuild_index() == 2
    assert await raw_archive.rebuild_index() == 0
    async with repo.sessions() as db:
        for rid, body in ((first, b"one"), (second, b"two")):
            row = await db.get(RawResponse, rid)
            assert raw_archive.read_archive(row)[1] == body
    with pytest.raises(ValueError, match="index"):
        raw_backup.snapshot(source, store, indexed=files + ["missing"])
    (store / "objects" / files[0]).write_bytes(b"corrupted")
    with pytest.raises(ValueError, match="checksum"):
        raw_backup.restore(manifest, tmp_path / "corrupt")
    assert not (tmp_path / "corrupt").exists()
    with pytest.raises(ValueError, match="checksum"):
        raw_backup.snapshot(source, store)
    assert (store / "latest").read_text() == manifest.name


def test_missing_files_mutation_and_legacy_restore(tmp_path):
    source = tmp_path / "raw_responses"
    store = tmp_path / "store"
    path = source / "wb/2026/12/13/post.raw"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"original")
    archive = tmp_path / "legacy.tar.gz"
    with tarfile.open(archive, "w:gz") as output:
        output.add(source, arcname="raw_responses")
    Path(str(archive) + ".sha256").write_text(raw_backup.digest(archive))
    raw_backup.restore(archive, tmp_path / "legacy")
    assert (tmp_path / "legacy" / path.relative_to(source)).read_bytes() == b"original"
    manifest = raw_backup.snapshot(source, store)
    path.write_bytes(b"changed")
    with pytest.raises(ValueError, match="Immutable"):
        raw_backup.snapshot(source, store)
    path.unlink()
    with pytest.raises(ValueError, match="missing"):
        raw_backup.snapshot(source, store)
    manifest.write_bytes(b"{}")
    with pytest.raises(ValueError, match="manifest"):
        raw_backup.restore(manifest)
