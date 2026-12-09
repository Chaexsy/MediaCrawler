"""Recurring runs retain task results and choose a fresh time window on actual start."""
from alembic import op
import sqlalchemy as sa

revision = "20261207_task_schedule_01"
down_revision = "20261207_note_regions_01"
branch_labels = depends_on = None


def upgrade():
    inspector = sa.inspect(op.get_bind())
    existing = {column["name"] for column in inspector.get_columns("crawler_tasks")}
    for column in (
        sa.Column("schedule_interval_minutes", sa.Integer(), nullable=True),
        sa.Column("next_run_at", sa.DateTime(), nullable=True),
        sa.Column("run_number", sa.Integer(), nullable=False, server_default="0"),
    ):
        if column.name not in existing:
            op.add_column("crawler_tasks", column)
    if "ix_crawler_tasks_next_run_at" not in {index["name"] for index in inspector.get_indexes("crawler_tasks")}:
        op.create_index("ix_crawler_tasks_next_run_at", "crawler_tasks", ["next_run_at"])
    op.execute("UPDATE crawler_tasks SET run_number = 1 WHERE started_at IS NOT NULL AND run_number = 0")


def downgrade():
    op.drop_index("ix_crawler_tasks_next_run_at", table_name="crawler_tasks")
    for name in ("run_number", "next_run_at", "schedule_interval_minutes"):
        op.drop_column("crawler_tasks", name)
