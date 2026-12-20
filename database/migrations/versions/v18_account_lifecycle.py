"""Account permissions, sign-in history and durable local logout jobs."""
from alembic import op
import sqlalchemy as sa

revision = "20261220_account_lifecycle_01"
down_revision = "20261220_account_names_01"
branch_labels = depends_on = None

ACCOUNT_COLUMNS = (
    sa.Column("nickname", sa.String(255)), sa.Column("remark", sa.String(120)),
    sa.Column("operations_json", sa.Text()), sa.Column("daily_budget", sa.Integer()),
    sa.Column("expires_at", sa.DateTime()), sa.Column("budget_day", sa.String(10)),
    sa.Column("used", sa.Integer(), nullable=False, server_default="0"),
    sa.Column("last_login_at", sa.DateTime()),
    sa.Column("login_required", sa.Boolean(), nullable=False, server_default="0"),
    sa.Column("deleted_at", sa.DateTime()), sa.Column("cleanup_action", sa.String(12)),
    sa.Column("cleanup_id", sa.String(36)), sa.Column("cleanup_until", sa.DateTime()),
    sa.Column("cleanup_error", sa.String(255)), sa.Column("cleanup_qr_json", sa.Text()),
)


def upgrade():
    inspector = sa.inspect(op.get_bind())
    if inspector.has_table("crawler_accounts"):
        existing = {c["name"] for c in inspector.get_columns("crawler_accounts")}
        for column in ACCOUNT_COLUMNS:
            if column.name not in existing:
                op.add_column("crawler_accounts", column)
    if inspector.has_table("crawler_sources"):
        cols = {c["name"]: c for c in inspector.get_columns("crawler_sources")}
        with op.batch_alter_table("crawler_sources") as batch:
            if "is_personal" not in cols:
                batch.add_column(sa.Column("is_personal", sa.Boolean(), nullable=False, server_default="0"))
            for key in ("expires_at", "daily_budget"):
                if not cols[key]["nullable"]:
                    batch.alter_column(key, existing_type=cols[key]["type"], nullable=True)


def downgrade():
    conn = op.get_bind()
    if conn.scalar(sa.text("SELECT count(*) FROM crawler_sources WHERE is_personal = 1")) or conn.scalar(
            sa.text("SELECT count(*) FROM crawler_accounts WHERE cleanup_id IS NOT NULL OR deleted_at IS NOT NULL")):
        raise RuntimeError("请使用发布前的配套备份回滚账号数据")
    with op.batch_alter_table("crawler_sources") as batch:
        batch.drop_column("is_personal")
        batch.alter_column("expires_at", existing_type=sa.DateTime(), nullable=False)
        batch.alter_column("daily_budget", existing_type=sa.Integer(), nullable=False)
    with op.batch_alter_table("crawler_accounts") as batch:
        for column in ACCOUNT_COLUMNS:
            batch.drop_column(column.name)
