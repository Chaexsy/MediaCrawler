"""Add scheduling, per-run metrics and the PC control outbox without rebuilding tasks."""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import MEDIUMTEXT

from database.task_models import PCControl

revision = '20261222_workbench_01'
down_revision = '20261220_bird_reward_01'
branch_labels = depends_on = None

large_text = sa.Text().with_variant(MEDIUMTEXT(), 'mysql')
columns = {
    'crawler_tasks': {
        'schedule_times_json': sa.Text(), 'min_interval_minutes': sa.Integer(),
        'schedule_enabled': sa.Boolean(), 'schedule_planned_at': sa.DateTime(),
        'last_round_end': sa.DateTime(), 'pending_keywords_json': large_text,
    },
    'crawler_task_runs': {
        'new_comment_count': sa.Integer(), 'duplicate_count': sa.Integer(),
        'incidents_json': large_text, 'query_snapshot_json': large_text, 'summary_json': large_text,
    },
}


def upgrade():
    conn = op.get_bind()
    inspector = sa.inspect(conn)
    for table, fields in columns.items():
        if not inspector.has_table(table):
            continue
        names = {c['name'] for c in inspector.get_columns(table)}
        for name, kind in fields.items():
            if name not in names:
                op.add_column(table, sa.Column(name, kind))
        if table == 'crawler_tasks' and {'status', 'finished_at', 'started_at'}.issubset(names):
            conn.execute(sa.text("UPDATE crawler_tasks SET last_round_end=finished_at "
                                 "WHERE status='completed' AND last_round_end IS NULL AND started_at IS NOT NULL"))
    PCControl.__table__.create(conn, checkfirst=True)


def downgrade():
    PCControl.__table__.drop(op.get_bind(), checkfirst=True)
    for table, fields in reversed(columns.items()):
        if not sa.inspect(op.get_bind()).has_table(table):
            continue
        for name in reversed(fields):
            op.drop_column(table, name)
