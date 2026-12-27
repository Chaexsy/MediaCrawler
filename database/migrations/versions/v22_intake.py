"""Scoped admission decisions, short-lived reviews, and request diagnostics."""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import DATETIME

from database.task_models import CrawlerContentExclusion, CrawlerIntakeReview

revision = '20261224_intake_01'
down_revision = '20261222_workbench_01'
branch_labels = depends_on = None

models = (CrawlerContentExclusion, CrawlerIntakeReview)
columns = {
    'crawler_task_runs': [sa.Column('intake_json', sa.Text())],
    'crawler_request_usage': [sa.Column(name, sa.Integer(), nullable=False, server_default='0')
                              for name in ('unmatched', 'parse_errors', 'network_errors')],
}


def request_time_precision(conn, precision):
    if conn.dialect.name != 'mysql':
        return
    inspector = sa.inspect(conn)
    for table in ('crawler_accounts', 'crawler_sources'):
        if not inspector.has_table(table):
            continue
        for column in inspector.get_columns(table):
            if column['name'] == 'last_request_at' and column['type'].fsp != precision:
                op.alter_column(table, 'last_request_at', type_=DATETIME(fsp=precision), existing_nullable=True)


def upgrade():
    conn = op.get_bind()
    inspector = sa.inspect(conn)
    for model in models:
        model.__table__.create(conn, checkfirst=True)
    for table, fields in columns.items():
        if inspector.has_table(table):
            names = {c['name'] for c in inspector.get_columns(table)}
            for field in fields:
                if field.name not in names:
                    op.add_column(table, field)
    request_time_precision(conn, 6)


def downgrade():
    conn = op.get_bind()
    request_time_precision(conn, None)
    for table, fields in columns.items():
        if sa.inspect(conn).has_table(table):
            for field in reversed(fields):
                op.drop_column(table, field.name)
    for model in reversed(models):
        model.__table__.drop(conn, checkfirst=True)
