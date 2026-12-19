"""Index existing post text and register destinations for identical still images."""

from alembic import op
import sqlalchemy as sa

from database.exact_content import text_digest

revision = "20261218_exact_content_01"
down_revision = "20261214_task_runs_media_01"
branch_labels = depends_on = None

POST_TABLES = ("xhs_note", "douyin_aweme", "weibo_note", "tieba_note")


def backfill(conn, name):
    table = sa.Table(name, sa.MetaData(), autoload_with=conn)
    body = "content" if name == "weibo_note" else "desc"
    if body not in table.c:
        return
    fields = [table.c.id, table.c[body]]
    if "title" in table.c:
        fields.append(table.c.title)
    query = sa.select(*fields).where(table.c.text_sha256.is_(None)).order_by(table.c.id).limit(500)
    if name == "weibo_note" and {"observed_us", "reusable_detail"}.issubset(table.c.keys()):
        # Long Weibo summaries can have identical prefixes but different full text.
        query = query.where(sa.or_(table.c.observed_us.is_(None), table.c.reusable_detail.is_(True)))
    update = table.update().where(table.c.id == sa.bindparam("row_id")).values(text_sha256=sa.bindparam("digest"))
    last_id = None
    while True:
        page = query if last_id is None else query.where(table.c.id > last_id)
        rows = conn.execute(page).mappings().all()
        if not rows:
            return
        values = [{"row_id": row["id"], "digest": digest} for row in rows
                  if (digest := text_digest(row.get("title"), row[body]))]
        if values:
            conn.execute(update, values)
        last_id = rows[-1]["id"]


def upgrade():
    from database.task_models import CrawlerMediaObject

    conn = op.get_bind()
    CrawlerMediaObject.__table__.create(conn, checkfirst=True)
    for name in POST_TABLES:
        inspector = sa.inspect(conn)
        if not inspector.has_table(name):
            continue
        if "text_sha256" not in {column["name"] for column in inspector.get_columns(name)}:
            op.add_column(name, sa.Column("text_sha256", sa.String(64)))
        backfill(conn, name)
        if not any(index["column_names"] == ["text_sha256"] for index in inspector.get_indexes(name)):
            op.create_index(f"ix_{name}_text_sha256", name, ["text_sha256"])


def downgrade():
    op.drop_table("crawler_media_objects")
    for name in POST_TABLES:
        if sa.inspect(op.get_bind()).has_table(name):
            op.drop_index(f"ix_{name}_text_sha256", table_name=name)
            op.drop_column(name, "text_sha256")
