"""Persist per-round request use, task authorization, progress and service waits."""
from datetime import timedelta, timezone
from email.utils import parsedate_to_datetime
import json

from alembic import op
import sqlalchemy as sa

revision = "20261213_request_controls_01"
down_revision = "20261208_browser_accounts_01"
branch_labels = depends_on = None


def restore_waits(conn):
    """Reconcile open legacy events without shortening a stored deadline or reopening history."""
    accounts = sa.table("crawler_accounts", sa.column("account_id"), sa.column("risk_state"),
        sa.column("risk_updated_at", sa.DateTime), sa.column("restriction_until", sa.DateTime),
        sa.column("cooldown_until", sa.DateTime))
    events = sa.table("crawler_account_risk_events", sa.column("event_id"), sa.column("account_id"),
        sa.column("state"), sa.column("evidence_json"), sa.column("resolved_at", sa.DateTime),
        sa.column("created_at", sa.DateTime), sa.column("restriction_until", sa.DateTime))
    rows = conn.execute(sa.select(events, accounts.c.risk_state, accounts.c.risk_updated_at,
        accounts.c.restriction_until.label("account_until"), accounts.c.cooldown_until).select_from(
            events.join(accounts, accounts.c.account_id == events.c.account_id)
        ).where(events.c.resolved_at.is_(None))).mappings().all()
    for row in rows:
        dates = [row["restriction_until"]]
        if row["state"] == row["risk_state"]:
            dates.append(row["account_until"])
        if row["state"] == "rate_limited":
            dates.append(row["cooldown_until"])
            try:
                value = str(json.loads(row["evidence_json"]).get("retry_after", "")).strip()
                if value.isdecimal() and int(value) > 86400:
                    dates.append((row["risk_updated_at"] or row["created_at"]) + timedelta(seconds=int(value)))
                elif value and not value.isdecimal():
                    parsed = parsedate_to_datetime(value)
                    if parsed.tzinfo:
                        dates.append(parsed.astimezone(timezone.utc).replace(tzinfo=None))
            except (AttributeError, TypeError, ValueError, OverflowError):
                # Keep malformed evidence open for manual inspection.
                pass
        until = max(filter(None, dates), default=None)
        if not until:
            continue
        if until != row["restriction_until"]:
            conn.execute(events.update().where(events.c.event_id == row["event_id"]).values(restriction_until=until))
        for column in (accounts.c.restriction_until, accounts.c.cooldown_until):
            if column.name == "cooldown_until" and row["state"] != "rate_limited":
                continue
            conn.execute(accounts.update().where(accounts.c.account_id == row["account_id"],
                sa.or_(column.is_(None), column < until)).values({column: until}))


def upgrade():
    conn = op.get_bind()
    additions = {
        "crawler_tasks": [
            sa.Column("request_budget", sa.Integer()),
            sa.Column("requests_used", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("authorization_until", sa.DateTime()),
        ],
        "crawler_task_shards": [sa.Column("last_progress_at", sa.DateTime())],
    }
    for table, columns in additions.items():
        existing = {column["name"] for column in sa.inspect(conn).get_columns(table)}
        for column in columns:
            if column.name not in existing:
                op.add_column(table, column)
    # Pass provenance only within this Alembic invocation. A later 5000 may be user-defined.
    op.get_context().config.attributes["v12_default_budgets"] = conn.scalars(sa.text(
        "SELECT task_id FROM crawler_tasks WHERE platform IN ('xhs','dy','wb') "
        "AND purpose='crawl' AND request_budget IS NULL"
    )).all()
    conn.execute(sa.text(
        "UPDATE crawler_tasks SET request_budget=5000 "
        "WHERE platform IN ('xhs','dy','wb') AND request_budget IS NULL"
    ))
    from database.task_models import CrawlerServiceWait

    CrawlerServiceWait.__table__.create(conn, checkfirst=True)
    restore_waits(conn)


def downgrade():
    op.drop_table("crawler_service_waits")
    op.drop_column("crawler_task_shards", "last_progress_at")
    for name in ("authorization_until", "requests_used", "request_budget"):
        op.drop_column("crawler_tasks", name)
