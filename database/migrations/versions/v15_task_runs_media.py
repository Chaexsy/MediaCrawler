"""Keep historical usage distinguishable from complete per-run accounting."""
from alembic import op
import sqlalchemy as sa

revision = "20261214_task_runs_media_01"
down_revision = "20261213_content_versions_01"
branch_labels = depends_on = None


def media_columns():
    return [sa.Column("image_object_keys", sa.Text()), sa.Column("video_preview_key", sa.String(160)),
            sa.Column("video_preview_source", sa.String(16)), sa.Column("media_status", sa.String(16)),
            sa.Column("media_updated_at", sa.BigInteger())]


def content_tables(conn):
    return {"xhs_note", "douyin_aweme", "weibo_note"}.intersection(sa.inspect(conn).get_table_names())


def upgrade():
    from database.task_models import CrawlerMediaJob, CrawlerRequestUsage, CrawlerTask, CrawlerTaskRun
    conn = op.get_bind()
    for table in content_tables(conn):
        existing = {col["name"] for col in sa.inspect(conn).get_columns(table)}
        for column in media_columns():
            if column.name not in existing:
                op.add_column(table, column)
    runs = CrawlerTaskRun.__table__
    runs.create(conn, checkfirst=True)
    CrawlerMediaJob.__table__.create(conn, checkfirst=True)
    defaults = op.get_context().config.attributes.pop("v12_default_budgets", [])
    tasks = CrawlerTask.__table__.c
    if defaults:
        conn.execute(sa.update(CrawlerTask).where(tasks.task_id.in_(defaults), tasks.request_budget == 5000)
                     .values(request_budget=None, updated_at=tasks.updated_at))
    usage = CrawlerRequestUsage.__table__.c
    high_water = dict(conn.execute(sa.select(usage.task_id, sa.func.max(usage.run_number))
                                   .group_by(usage.task_id)).all())
    existing = set(conn.execute(sa.select(runs.c.task_id, runs.c.run_number)).all())
    for task in conn.execute(sa.select(tasks.task_id, tasks.run_number, tasks.started_at, tasks.status,
                                       tasks.finished_at).where(tasks.platform.in_(("xhs", "dy", "wb")))).all():
        last = max(task.run_number, high_water.get(task.task_id, 0))
        for number in range(1, last + 1):
            if (task.task_id, number) in existing:
                continue
            current = number == task.run_number and task.started_at is not None
            done = current and task.status in ("completed", "failed", "stopped")
            conn.execute(runs.insert().values(task_id=task.task_id, run_number=number,
                started_at=task.started_at if current else None, finished_at=task.finished_at if done else None,
                statistics_complete=False))


def downgrade():
    op.drop_table("crawler_media_jobs")
    op.drop_table("crawler_task_runs")
    for table in content_tables(op.get_bind()):
        for column in media_columns():
            op.drop_column(table, column.name)
