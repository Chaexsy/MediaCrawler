"""One canonical post per platform. Import provenance is independent of account grants."""
from datetime import datetime
import json

from alembic import op
import sqlalchemy as sa

from database import task_models as m

revision = '20261226_workbuddy_01'
down_revision = '20261224_intake_01'
branch_labels = depends_on = None
tables = (m.ContentSource, m.WorkbuddyObservation, m.WorkbuddyRun, m.WorkbuddyJob, m.WorkbuddyMedia)
posts = [('xhs', 'xhs_note', 'note_id'), ('dy', 'douyin_aweme', 'aweme_id'), ('wb', 'weibo_note', 'note_id')]


def upgrade():
    conn = op.get_bind()
    for model in tables:
        model.__table__.create(conn, checkfirst=True)
    for platform, name, key in posts:
        inspector = sa.inspect(conn)
        if not inspector.has_table(name):
            continue
        columns = {field['name'] for field in inspector.get_columns(name)}
        if 'video_object_key' not in columns:
            op.add_column(name, sa.Column('video_object_key', sa.String(160)))
        if key not in columns:
            continue
        stamp = 'add_ts' if 'add_ts' in columns else 'NULL'
        word = 'source_keyword' if 'source_keyword' in columns else 'NULL'
        rows = conn.execute(sa.text(f'''SELECT `{key}`, {stamp}, {word} FROM `{name}` p
            WHERE `{key}` IS NOT NULL AND NOT EXISTS (SELECT 1 FROM crawler_content_sources s
            WHERE s.platform=:platform AND s.business_id=p.`{key}` AND s.channel='glimmer')'''),
            {'platform': platform})
        while page := rows.fetchmany(500):
            values = []
            for identity, ts, keyword in page:
                when = datetime.utcfromtimestamp(ts / 1000 if ts > 10**11 else ts) if ts else datetime.utcnow()
                values.append(dict(platform=platform, business_id=identity, channel='glimmer',
                                   keywords=json.dumps([keyword] if keyword else [], ensure_ascii=False),
                                   first_seen_at=when, last_seen_at=when))
            conn.execute(m.ContentSource.__table__.insert(), values)


def downgrade():
    conn = op.get_bind()
    for _, name, _ in posts:
        if sa.inspect(conn).has_table(name) and 'video_object_key' in {c['name'] for c in sa.inspect(conn).get_columns(name)}:
            op.drop_column(name, 'video_object_key')
    for model in reversed(tables):
        model.__table__.drop(conn, checkfirst=True)
