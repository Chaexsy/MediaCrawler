"""Classify in place. Existing posts and comments remain authoritative."""
from alembic import op
import sqlalchemy as sa

revision = "20261220_bird_governance_01"
down_revision = "20261220_account_lifecycle_01"
branch_labels = depends_on = None

TABLES = (
    "xhs_note", "xhs_note_comment", "douyin_aweme", "douyin_aweme_comment",
    "weibo_note", "weibo_note_comment", "tieba_note", "tieba_comment",
    "bilibili_video", "bilibili_video_comment", "bilibili_up_dynamic",
    "kuaishou_video", "kuaishou_video_comment", "zhihu_content", "zhihu_comment",
)
COLUMNS = {
    "bird_category": sa.String(16), "bird_priority": sa.Integer(),
    "bird_tags": sa.Text(), "bird_species": sa.String(255), "bird_details": sa.Text(),
    "bird_method": sa.String(24), "bird_review": sa.Boolean(), "bird_revision": sa.Integer(),
    "bird_input_hash": sa.String(64), "bird_checked_ts": sa.BigInteger(), "bird_updated_at": sa.BigInteger(),
}


def upgrade():
    conn = op.get_bind()
    inspector = sa.inspect(conn)
    for name in TABLES:
        if not inspector.has_table(name):
            continue
        existing = {col["name"] for col in inspector.get_columns(name)}
        missing = [key for key in COLUMNS if key not in existing]
        if missing and conn.dialect.name == "mysql":
            additions = ", ".join(f"ADD COLUMN `{key}` {COLUMNS[key].compile(dialect=conn.dialect)} NULL" for key in missing)
            op.execute(f"ALTER TABLE `{name}` {additions}, ALGORITHM=INSTANT")
        else:
            for key in missing:
                op.add_column(name, sa.Column(key, COLUMNS[key]))
        if not any(idx["column_names"] == ["bird_category"] for idx in inspector.get_indexes(name)):
            op.create_index(f"ix_{name}_bird_category", name, ["bird_category"])


def downgrade():
    conn = op.get_bind()
    for name in TABLES:
        if sa.inspect(conn).has_table(name):
            op.drop_index(f"ix_{name}_bird_category", table_name=name)
            for key in COLUMNS:
                op.drop_column(name, key)
