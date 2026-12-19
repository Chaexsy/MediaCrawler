"""Preserve legacy ownership. A historical row has no proven reuse scope until observed."""
from alembic import op
import sqlalchemy as sa

revision = "20261213_content_versions_01"
down_revision = "20261213_source_budgets_01"
branch_labels = depends_on = None


def additions():
    yield "crawler_tasks", [sa.Column("refresh_used", sa.Integer(), nullable=False, server_default="0")]
    for name in ("xhs_note", "douyin_aweme", "weibo_note"):
        yield name, [
            sa.Column("content_version", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("lead_status", sa.String(16), nullable=False, server_default="pending"),
            sa.Column("withdrawn", sa.Boolean(), nullable=False, server_default="0"),
            sa.Column("observed_us", sa.BigInteger()),
            sa.Column("observed_source", sa.String(36)),
            sa.Column("observed_grant", sa.Integer()),
            sa.Column("last_response_id", sa.String(36)),
            sa.Column("reusable_detail", sa.Boolean(), nullable=False, server_default="0"),
        ]


def upgrade():
    from database.task_models import CrawlerContentChange, CrawlerQueryHit
    conn = op.get_bind()
    tables = set(sa.inspect(conn).get_table_names())
    for table, columns in additions():
        # Some legacy installations retain just one platform's results.
        if table not in tables:
            continue
        existing = {col["name"] for col in sa.inspect(conn).get_columns(table)}
        for column in columns:
            if column.name not in existing:
                op.add_column(table, column)
    CrawlerQueryHit.__table__.create(conn, checkfirst=True)
    CrawlerContentChange.__table__.create(conn, checkfirst=True)


def downgrade():
    op.drop_table("crawler_content_changes")
    op.drop_table("crawler_query_hits")
    tables = set(sa.inspect(op.get_bind()).get_table_names())
    for table, columns in additions():
        if table not in tables:
            continue
        for column in columns:
            op.drop_column(table, column.name)
