"""Independent response writers against a disposable migrated MySQL database."""
import asyncio
import os
import sys
from pathlib import Path

import pytest
from sqlalchemy import select

from api.services import task_store
from database.raw_archive import read_archive
from database.raw_models import RawResponse


@pytest.mark.asyncio
@pytest.mark.skipif(os.getenv("MEDIACRAWLER_RUN_MYSQL_QA") != "1", reason="requires a disposable MySQL fixture")
async def test_mysql_processes_keep_every_response_version(tmp_path, monkeypatch):
    monkeypatch.setenv("MEDIACRAWLER_RAW_DIR", str(tmp_path / "raw"))
    script = """
import asyncio,sys
from database.raw_archive import capture
async def main():
    for iteration in range(3):
        await capture('xhs', 'GET', 'https://example.test/raw', ('辽宁-'+sys.argv[1]+'-'+str(iteration)).encode())
asyncio.run(main())
"""
    processes = await asyncio.gather(*(asyncio.create_subprocess_exec(sys.executable, "-c", script, str(index)) for index in range(2)))
    assert await asyncio.gather(*(process.wait() for process in processes)) == [0, 0]
    repo = task_store.TaskRepository()
    try:
        async with repo.sessions() as db:
            rows = list(await db.scalars(select(RawResponse).where(RawResponse.endpoint == "https://example.test/raw")))
        assert len(rows) == 6
        assert {read_archive(row)[1] for row in rows} == {f"辽宁-{worker}-{iteration}".encode() for worker in range(2) for iteration in range(3)}
        assert len(list(Path(os.environ["MEDIACRAWLER_RAW_DIR"]).rglob("*.raw"))) == 6
    finally:
        await repo.close()
