"""Index complete platform response archives without rewriting existing results."""
from alembic import op

revision = "20261207_raw_responses_01"
down_revision = "20261207_xhs_ip_location_01"
branch_labels = depends_on = None


def upgrade():
    from database.raw_models import Base
    Base.metadata.create_all(op.get_bind())


def downgrade():
    op.drop_table("crawler_raw_responses")
