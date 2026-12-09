"""Programmatic Alembic entry point used by ECS and local SQLite."""

import asyncio
from pathlib import Path
from sqlalchemy import inspect
from alembic.script import ScriptDirectory
from alembic.runtime.migration import MigrationContext
from alembic import command
from alembic.config import Config


def configuration(connection):
    cfg = Config()
    cfg.set_main_option("script_location", str(Path(__file__).parent / "migrations"))
    cfg.attributes["connection"] = connection
    return cfg


def up_to_date(connection):
    context = MigrationContext.configure(connection, opts={"version_table": "crawler_schema_version"})
    return set(context.get_current_heads()) == set(
        ScriptDirectory.from_config(configuration(connection)).get_heads()
    )


def upgrade(connection):
    if up_to_date(connection):
        return
    if (
        connection.dialect.name == "sqlite"
        and connection.engine.url.database not in (None, ":memory:")
        and inspect(connection).get_table_names()
    ):
        import sqlite3
        from contextlib import closing
        from tempfile import NamedTemporaryFile

        path = Path(connection.engine.url.database)
        with NamedTemporaryFile(
            dir=path.parent, prefix=path.name + ".pre-migration-", suffix=".bak", delete=False
        ) as f:
            backup = Path(f.name)
        with closing(sqlite3.connect(path)) as src, closing(sqlite3.connect(backup)) as dst:
            src.backup(dst)
            if dst.execute("PRAGMA integrity_check").fetchone() != ("ok",):
                raise RuntimeError("SQLite 备份校验失败")
    command.upgrade(configuration(connection), "head")


async def main():
    from api.services.task_store import get_task_repository

    repo = get_task_repository()
    async with repo.engine.begin() as conn:
        import sys

        if "--check" in sys.argv:
            current = await conn.run_sync(up_to_date)
            print("current" if current else "pending")
        else:
            await conn.run_sync(upgrade)
    await repo.close()


if __name__ == "__main__":
    asyncio.run(main())
