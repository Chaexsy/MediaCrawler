"""Store public XHS nicknames and the selected note location."""

from alembic import op
import sqlalchemy as sa

revision = "20261124_xhs_location_01"
down_revision = "20261124_queue_01"
branch_labels = depends_on = None


def upgrade():
    inspector = sa.inspect(op.get_bind())
    if "xhs_note" not in inspector.get_table_names():
        return
    columns = {column["name"] for column in inspector.get_columns("xhs_note")}
    if "location" not in columns:
        op.add_column(
            "xhs_note",
            sa.Column("location", sa.Text(), nullable=True, comment="笔记发布时选择的地点"),
        )


def downgrade():
    inspector = sa.inspect(op.get_bind())
    if "xhs_note" in inspector.get_table_names():
        columns = {column["name"] for column in inspector.get_columns("xhs_note")}
        if "location" in columns:
            op.drop_column("xhs_note", "location")
