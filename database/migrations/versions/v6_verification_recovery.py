"""Persist account request cooldowns across workers and restarts."""
from alembic import op
import sqlalchemy as sa

revision = "20261207_verification_01"
down_revision = "20261128_worker_controls_01"
branch_labels = depends_on = None


def upgrade():
    existing = {c["name"] for c in sa.inspect(op.get_bind()).get_columns("crawler_accounts")}
    for column in (
        sa.Column("cooldown_until", sa.DateTime(), nullable=True),
        sa.Column("slow_until", sa.DateTime(), nullable=True),
        sa.Column("rate_limit_attempts", sa.Integer(), nullable=False, server_default="0"),
    ):
        if column.name not in existing:
            op.add_column("crawler_accounts", column)


def downgrade():
    for name in ("rate_limit_attempts", "slow_until", "cooldown_until"):
        op.drop_column("crawler_accounts", name)
