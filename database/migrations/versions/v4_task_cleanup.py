"""Durable task artifact cleanup."""

from alembic import op
import sqlalchemy as sa

revision = "20261128_task_cleanup_01"
down_revision = "20261125_xhs_app_place_01"
branch_labels = None
depends_on = None


def upgrade():
    if not sa.inspect(op.get_bind()).has_table("crawler_artifact_cleanup"):
        op.create_table(
            "crawler_artifact_cleanup",
            sa.Column("task_id", sa.String(36), primary_key=True),
            sa.Column("cleanup_id", sa.String(36), nullable=False),
            sa.Column("created_at", sa.DateTime(), nullable=False),
        )


def downgrade():
    op.drop_table("crawler_artifact_cleanup")
