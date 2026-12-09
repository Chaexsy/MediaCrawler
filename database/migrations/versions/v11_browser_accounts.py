"""Persist browser environment, account restrictions and idempotent account switches."""
import hashlib
import json
from datetime import datetime

from alembic import op
import sqlalchemy as sa

revision = "20261208_browser_accounts_01"
down_revision = "20261207_raw_responses_01"
branch_labels = depends_on = None


def upgrade():
    conn = op.get_bind()
    additions = {
        "crawler_accounts": [
            sa.Column("risk_state", sa.String(32), nullable=False, server_default="clear"),
            sa.Column("risk_reason", sa.Text()),
            sa.Column("restriction_until", sa.DateTime()),
            sa.Column("risk_updated_at", sa.DateTime()),
            sa.Column("last_request_at", sa.DateTime()),
        ],
        "crawler_tasks": [sa.Column("risk_event_ids_json", sa.Text(), nullable=False, server_default=sa.text("('[]')"))],
        "crawler_runtime": [sa.Column("environment_json", sa.Text())],
    }
    for table, columns in additions.items():
        existing = {c["name"] for c in sa.inspect(conn).get_columns(table)}
        for column in columns:
            if column.name not in existing:
                op.add_column(table, column)
    from database.task_models import CrawlerAccountSwitch, CrawlerRiskEvent
    CrawlerAccountSwitch.__table__.create(conn, checkfirst=True)
    CrawlerRiskEvent.__table__.create(conn, checkfirst=True)
    rows = conn.execute(sa.text("SELECT task_id, storage_json, config_fingerprint FROM crawler_tasks WHERE platform IN ('xhs','dy','wb')")).mappings().all()
    for row in rows:
        storage = json.loads(row["storage_json"])
        if storage.get("headless") is not False:
            storage["headless"] = False
            fingerprint = hashlib.sha256((row["config_fingerprint"] + ":headed-v1").encode()).hexdigest()
            conn.execute(sa.text("UPDATE crawler_tasks SET storage_json=:storage, config_fingerprint=:fingerprint WHERE task_id=:tid"),
                         dict(storage=json.dumps(storage), fingerprint=fingerprint, tid=row["task_id"]))
            conn.execute(sa.text("INSERT INTO crawler_events (task_id,event_type,payload_json,created_at) VALUES (:tid,'browser_environment',:payload,:now)"),
                         dict(tid=row["task_id"], payload=json.dumps({"message": "浏览器环境升级，任务统一使用有界面 Chromium", "headless": False}, ensure_ascii=False), now=datetime.utcnow()))


def downgrade():
    op.drop_table("crawler_account_switches")
    op.drop_table("crawler_account_risk_events")
    op.drop_column("crawler_runtime", "environment_json")
    op.drop_column("crawler_tasks", "risk_event_ids_json")
    for name in ("risk_state", "risk_reason", "restriction_until", "risk_updated_at", "last_request_at"):
        op.drop_column("crawler_accounts", name)
