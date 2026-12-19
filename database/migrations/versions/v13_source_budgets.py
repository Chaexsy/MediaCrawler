"""Add explicit source permissions and daily usage. Existing accounts start unbound."""
from alembic import op
import sqlalchemy as sa

revision = "20261213_source_budgets_01"
down_revision = "20261213_request_controls_01"
branch_labels = depends_on = None

columns = {
    "crawler_accounts": [sa.Column("source_id", sa.String(36)), sa.Column("last_business_at", sa.DateTime())],
    "crawler_tasks": [
        sa.Column("round_comments", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_page_at", sa.DateTime()), sa.Column("error_code", sa.String(40)),
    ],
    "crawler_task_comment_map": [sa.Column("run_number", sa.Integer())],
    "crawler_account_risk_events": [
        sa.Column("review_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_review_at", sa.DateTime()),
    ],
}
indexes = {
    "ix_crawler_accounts_source_id": ("crawler_accounts", ["source_id"]),
    "ix_comment_run_post": ("crawler_task_comment_map", ["task_id", "run_number", "content_id"]),
}


def upgrade():
    from database.task_models import CrawlerRequestUsage, CrawlerSource

    conn = op.get_bind()
    for table, additions in columns.items():
        existing = {column["name"] for column in sa.inspect(conn).get_columns(table)}
        for column in additions:
            if column.name not in existing:
                op.add_column(table, column)
    for name, (table, fields) in indexes.items():
        if name not in {index["name"] for index in sa.inspect(conn).get_indexes(table)}:
            op.create_index(name, table, fields)
    CrawlerSource.__table__.create(conn, checkfirst=True)
    CrawlerRequestUsage.__table__.create(conn, checkfirst=True)


def downgrade():
    op.drop_table("crawler_request_usage")
    op.drop_table("crawler_sources")
    for name, (table, _) in indexes.items():
        op.drop_index(name, table_name=table)
    for table, additions in columns.items():
        for column in additions:
            op.drop_column(table, column.name)
