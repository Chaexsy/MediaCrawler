"""Keep rewards and model progress on the original posts and comments."""
from alembic import op
import sqlalchemy as sa

from database.migrations.versions.v19_bird_governance import TABLES

revision = "20261220_bird_reward_01"
down_revision = "20261220_bird_governance_01"
branch_labels = depends_on = None


def upgrade():
    conn = op.get_bind()
    inspector = sa.inspect(conn)
    for table in TABLES:
        if not inspector.has_table(table):
            continue
        names = {column["name"] for column in inspector.get_columns(table)}
        for key, size, label in [("bird_reward", 8, "丢失寻鸟的酬谢承诺，有偿、无偿或未说明"),
                                 ("bird_ai_status", 12, "疑难文本的模型校阅进度")]:
            if key not in names:
                op.add_column(table, sa.Column(key, sa.String(size), comment=label))


def downgrade():
    for table in TABLES:
        if sa.inspect(op.get_bind()).has_table(table):
            op.drop_column(table, "bird_ai_status")
            op.drop_column(table, "bird_reward")
