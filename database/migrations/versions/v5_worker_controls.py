"""Worker registration and persistent task admission control."""

from alembic import op
import sqlalchemy as sa

revision = "20261128_worker_controls_01"
down_revision = "20261128_task_cleanup_01"
branch_labels = depends_on = None


def upgrade():
    existing = {c["name"] for c in sa.inspect(op.get_bind()).get_columns("crawler_runtime")}
    for column in (
        sa.Column("accepting_tasks", sa.Boolean(), nullable=False, server_default="1"),
        sa.Column("started_at", sa.DateTime(), nullable=True),
        sa.Column("hostname", sa.String(255), nullable=True),
        sa.Column("process_id", sa.Integer(), nullable=True),
    ):
        if column.name not in existing:
            op.add_column("crawler_runtime", column)


def downgrade():
    for name in ("process_id", "hostname", "started_at", "accepting_tasks"):
        op.drop_column("crawler_runtime", name)
