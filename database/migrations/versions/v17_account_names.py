"""Replace task-derived account labels while preserving identities and profiles."""
from collections import defaultdict

from alembic import op
import sqlalchemy as sa

from database.account_names import account_name

revision = "20261220_account_names_01"
down_revision = "20261218_exact_content_01"
branch_labels = depends_on = None


def upgrade():
    conn = op.get_bind()
    inspector = sa.inspect(conn)
    if not inspector.has_table("crawler_accounts"):
        return
    if "legacy_default" not in {col["name"] for col in inspector.get_columns("crawler_accounts")}:
        op.add_column("crawler_accounts", sa.Column("legacy_default", sa.Boolean(), nullable=False, server_default="0"))
    accounts = sa.Table("crawler_accounts", sa.MetaData(), autoload_with=conn)
    cols = accounts.c
    rows = conn.execute(sa.select(cols.account_id, cols.platform, cols.name, cols.login_type)
                        .order_by(cols.created_at, cols.account_id)).all()
    # Reserve user-defined aliases first, including names matching the new numbering scheme.
    reserved = defaultdict(set)
    pending = []
    legacy = set()
    for row in rows:
        name = row.name.strip()
        taken = reserved[row.platform]
        if not name or name.endswith(" · 登录账号") or name == "旧版控制台" or name.casefold() in taken:
            pending.append(row)
        else:
            taken.add(name.casefold())
            if name != row.name:
                conn.execute(accounts.update().where(cols.account_id == row.account_id).values(name=name))
    for row in pending:
        taken = reserved[row.platform]
        name = account_name(row.platform, taken)
        taken.add(name.casefold())
        key = (row.platform, row.login_type)
        values = {"name": name}
        if row.name == "旧版控制台" and key not in legacy:
            legacy.add(key)
            values["legacy_default"] = True
        conn.execute(accounts.update().where(cols.account_id == row.account_id).values(**values))


def downgrade():
    conn = op.get_bind()
    if sa.inspect(conn).has_table("crawler_accounts"):
        accounts = sa.Table("crawler_accounts", sa.MetaData(), autoload_with=conn)
        conn.execute(accounts.update().where(accounts.c.legacy_default.is_(True)).values(name="旧版控制台"))
        op.drop_column("crawler_accounts", "legacy_default")
