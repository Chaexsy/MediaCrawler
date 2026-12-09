"""Retain public XHS IP region names and backfill province labels when available."""
from alembic import op
import sqlalchemy as sa

revision = "20261207_xhs_ip_location_01"
down_revision = "20261207_task_schedule_01"
branch_labels = depends_on = None


def upgrade():
    from config.regions import ip_region, public_ip_location

    connection = op.get_bind()
    for name in ("xhs_note", "xhs_note_comment"):
        existing = {c["name"] for c in sa.inspect(connection).get_columns(name)}
        if "ip_location" not in existing:
            op.add_column(name, sa.Column("ip_location", sa.String(64), nullable=True))
        table = sa.Table(name, sa.MetaData(), autoload_with=connection)
        last_id = 0
        while True:
            rows = connection.execute(sa.select(table).where(
                table.c.id > last_id, table.c.ip_location.is_not(None), table.c.ip_location != ""
            ).order_by(table.c.id).limit(500)).mappings().all()
            if not rows:
                break
            for row in rows:
                values = {"ip_location": public_ip_location(row) or None}
                if not row["province"]:
                    values.update(ip_region(values))
                connection.execute(table.update().where(table.c.id == row["id"]).values(**values))
            last_id = rows[-1]["id"]


def downgrade():
    for name in ("xhs_note_comment", "xhs_note"):
        op.drop_column(name, "ip_location")
