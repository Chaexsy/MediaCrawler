"""Keep the full App label confirmed by an operator alongside the public place."""

from alembic import op
import sqlalchemy as sa

revision = "20261125_xhs_app_place_01"
down_revision = "20261124_xhs_location_01"
branch_labels = None
depends_on = None


def upgrade():
    inspector = sa.inspect(op.get_bind())
    if inspector.has_table("xhs_note") and not any(
        column["name"] == "app_location_label" for column in inspector.get_columns("xhs_note")
    ):
        op.add_column("xhs_note", sa.Column(
            "app_location_label", sa.Text(), nullable=True, comment="人工在小红书 App 核对的完整地点标签"
        ))


def downgrade():
    inspector = sa.inspect(op.get_bind())
    if inspector.has_table("xhs_note") and any(
        column["name"] == "app_location_label" for column in inspector.get_columns("xhs_note")
    ):
        op.drop_column("xhs_note", "app_location_label")
