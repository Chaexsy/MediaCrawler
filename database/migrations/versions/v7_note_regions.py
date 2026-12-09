"""Persist and backfill province/city labels from already collected public note text."""

from alembic import op
import sqlalchemy as sa

revision = "20261207_note_regions_01"
down_revision = "20261207_verification_01"
branch_labels = depends_on = None


def upgrade():
    connection = op.get_bind()
    from database.models import Base

    Base.metadata.create_all(connection)
    for table_name in sorted(Base.metadata.tables):
        _upgrade_table(connection, table_name)


def _upgrade_table(connection, table_name):
    existing = {column["name"] for column in sa.inspect(connection).get_columns(table_name)}
    for column in (
        sa.Column("province", sa.String(64), nullable=True),
        sa.Column("city", sa.String(64), nullable=True),
        sa.Column("region_source", sa.String(32), nullable=True),
        sa.Column("region_evidence", sa.Text(), nullable=True),
    ):
        if column.name not in existing:
            op.add_column(table_name, column)
    indexes = {index["name"] for index in sa.inspect(connection).get_indexes(table_name)}
    for name in ("province", "city"):
        index_name = "ix_" + table_name + "_" + name
        if index_name not in indexes:
            op.create_index(index_name, table_name, [name])

    from config.regions import note_region

    table = sa.Table(table_name, sa.MetaData(), autoload_with=connection)
    last_id = 0
    while True:
        rows = connection.execute(sa.select(table).where(table.c.id > last_id).order_by(table.c.id).limit(500)).mappings().all()
        if not rows:
            break
        for row in rows:
            if not row["region_source"]:
                connection.execute(table.update().where(table.c.id == row["id"]).values(**note_region(dict(row))))
        last_id = rows[-1]["id"]


def downgrade():
    from database.models import Base

    for table_name in sorted(Base.metadata.tables):
        for name in ("city", "province"):
            op.drop_index("ix_" + table_name + "_" + name, table_name=table_name)
        for name in ("region_evidence", "region_source", "city", "province"):
            op.drop_column(table_name, name)
