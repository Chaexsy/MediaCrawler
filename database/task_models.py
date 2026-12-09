# -*- coding: utf-8 -*-
"""Persistent task, account and proxy models for the multi-task crawler."""

from __future__ import annotations

from datetime import datetime
from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)

from sqlalchemy.orm import declarative_base

Base = declarative_base()
Serial = BigInteger().with_variant(Integer, "sqlite")


class CrawlerTask(Base):
    __tablename__ = "crawler_tasks"

    task_id = Column(String(36), primary_key=True)
    name = Column(String(255), nullable=False)
    platform = Column(String(32), nullable=False, index=True)
    crawler_type = Column(String(32), nullable=False)
    login_type = Column(String(32), nullable=False, default="qrcode")
    purpose = Column(String(16), nullable=False, default="crawl")
    legacy = Column(Boolean, nullable=False, default=False, index=True)
    targets_json = Column(Text, nullable=False, default="[]")
    filters_json = Column(Text, nullable=False, default="{}")
    account_ids_json = Column(Text, nullable=False, default="[]")
    proxy_pool_id = Column(String(36), nullable=True, index=True)
    save_option = Column(String(32), nullable=False, default="db")
    storage_json = Column(Text, nullable=False, default="{}")
    recovery_policy = Column(String(32), nullable=False, default="auto")
    schedule_interval_minutes = Column(Integer, nullable=True)
    next_run_at = Column(DateTime(timezone=True), nullable=True, index=True)
    run_number = Column(Integer, nullable=False, default=0)
    status = Column(String(32), nullable=False, default="draft", index=True)
    control_requested = Column(String(16), nullable=False, default="")
    total_quota = Column(Integer, nullable=True)
    total_comment_quota = Column(Integer, nullable=True)
    content_count = Column(Integer, nullable=False, default=0)
    comment_count = Column(Integer, nullable=False, default=0)
    failure_count = Column(Integer, nullable=False, default=0)
    duplicate_count = Column(Integer, nullable=False, default=0)
    current_target = Column(Text, nullable=True)
    current_page = Column(Integer, nullable=False, default=1)
    current_offset = Column(Integer, nullable=False, default=0)
    current_cursor = Column(Text, nullable=True)
    current_since_id = Column(Text, nullable=True)
    current_search_id = Column(Text, nullable=True)
    current_account_id = Column(String(36), nullable=True)
    current_proxy_lease_id = Column(String(36), nullable=True)
    current_worker_id = Column(String(128), nullable=True)
    heartbeat_at = Column(DateTime(timezone=True), nullable=True)
    config_fingerprint = Column(String(64), nullable=False, default="")
    checkpoint_version = Column(Integer, nullable=False, default=0)
    last_error = Column(Text, nullable=True)
    started_at = Column(DateTime(timezone=True), nullable=True)
    risk_event_ids_json = Column(Text, nullable=False, default="[]")
    finished_at = Column(DateTime(timezone=True), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )


class CrawlerTaskShard(Base):
    __tablename__ = "crawler_task_shards"

    shard_id = Column(String(36), primary_key=True)
    task_id = Column(
        String(36),
        ForeignKey("crawler_tasks.task_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    target = Column(Text, nullable=False)
    target_index = Column(Integer, nullable=False, default=0)
    status = Column(String(32), nullable=False, default="queued", index=True)
    current_page = Column(Integer, nullable=False, default=1)
    current_offset = Column(Integer, nullable=False, default=0)
    current_cursor = Column(Text, nullable=True)
    current_since_id = Column(Text, nullable=True)
    current_search_id = Column(Text, nullable=True)
    account_id = Column(String(36), nullable=True, index=True)
    proxy_lease_id = Column(String(36), nullable=True, index=True)
    worker_id = Column(String(128), nullable=True, index=True)
    lease_token = Column(String(36), nullable=True, unique=True)
    attempts = Column(Integer, nullable=False, default=0)
    heartbeat_at = Column(DateTime(timezone=True), nullable=True)
    last_error = Column(Text, nullable=True)
    next_run_at = Column(DateTime(timezone=True), nullable=True, index=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )

    __table_args__ = (Index("ix_task_shards_claim", "status", "next_run_at"),)


class CrawlerCheckpoint(Base):
    __tablename__ = "crawler_checkpoints"

    id = Column(Serial, primary_key=True, autoincrement=True)
    task_id = Column(
        String(36),
        ForeignKey("crawler_tasks.task_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    shard_id = Column(
        String(36),
        ForeignKey("crawler_task_shards.shard_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    scope = Column(String(128), nullable=False)
    __table_args__ = (UniqueConstraint("shard_id", "scope", name="uq_checkpoint_scope"),)
    boundary = Column(String(32), nullable=False, default="page")
    payload_json = Column(Text, nullable=False, default="{}")
    version = Column(Integer, nullable=False, default=1)
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)


class CrawlerEvent(Base):
    __tablename__ = "crawler_events"

    id = Column(Serial, primary_key=True, autoincrement=True)
    task_id = Column(
        String(36),
        ForeignKey("crawler_tasks.task_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    shard_id = Column(String(36), nullable=True, index=True)
    event_type = Column(String(64), nullable=False)
    payload_json = Column(Text, nullable=False, default="{}")
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)


class CrawlerTaskLog(Base):
    __tablename__ = "crawler_task_logs"

    id = Column(Serial, primary_key=True, autoincrement=True)
    task_id = Column(
        String(36),
        ForeignKey("crawler_tasks.task_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    shard_id = Column(String(36), nullable=True, index=True)
    level = Column(String(16), nullable=False, default="info")
    message = Column(Text, nullable=False)
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)


class CrawlerTaskContentMap(Base):
    __tablename__ = "crawler_task_content_map"

    id = Column(Serial, primary_key=True, autoincrement=True)
    task_id = Column(
        String(36), ForeignKey("crawler_tasks.task_id", ondelete="CASCADE"), nullable=False
    )
    platform = Column(String(32), nullable=False)
    content_id = Column(String(255), nullable=False)
    account_id = Column(String(36), nullable=True, index=True)
    result_table = Column(String(128), nullable=False)
    result_id = Column(String(64), nullable=True)
    shard_id = Column(String(36), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("task_id", "platform", "content_id", name="uq_task_content"),
    )


class CrawlerTaskCommentMap(Base):
    __tablename__ = "crawler_task_comment_map"

    id = Column(Serial, primary_key=True, autoincrement=True)
    task_id = Column(
        String(36), ForeignKey("crawler_tasks.task_id", ondelete="CASCADE"), nullable=False
    )
    platform = Column(String(32), nullable=False)
    comment_id = Column(String(255), nullable=False)
    content_id = Column(String(255), nullable=True)
    account_id = Column(String(36), nullable=True, index=True)
    result_table = Column(String(128), nullable=False)
    result_id = Column(String(64), nullable=True)
    shard_id = Column(String(36), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("task_id", "platform", "comment_id", name="uq_task_comment"),
    )


class CrawlerAccount(Base):
    __tablename__ = "crawler_accounts"

    account_id = Column(String(36), primary_key=True)
    name = Column(String(255), nullable=False)
    platform = Column(String(32), nullable=False, index=True)
    login_type = Column(String(32), nullable=False, default="qrcode")
    login_status = Column(String(32), nullable=False, default="unknown", index=True)
    profile_path = Column(String(512), nullable=False)
    encrypted_cookies = Column(Text, nullable=True)
    last_verified_at = Column(DateTime(timezone=True), nullable=True)
    cooldown_until = Column(DateTime(timezone=True), nullable=True)
    slow_until = Column(DateTime(timezone=True), nullable=True)
    rate_limit_attempts = Column(Integer, nullable=False, default=0, server_default="0")
    failure_count = Column(Integer, nullable=False, default=0)
    needs_attention = Column(Boolean, nullable=False, default=False)
    risk_state = Column(String(32), nullable=False, default="clear", server_default="clear")
    risk_reason = Column(Text, nullable=True)
    restriction_until = Column(DateTime, nullable=True)
    risk_updated_at = Column(DateTime, nullable=True)
    last_request_at = Column(DateTime, nullable=True)
    last_error = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )


class CrawlerProxyPool(Base):
    __tablename__ = "crawler_proxy_pools"

    pool_id = Column(String(36), primary_key=True)
    name = Column(String(255), nullable=False)
    provider = Column(String(64), nullable=False, default="static")
    enabled = Column(Boolean, nullable=False, default=True)
    config_json = Column(Text, nullable=False, default="{}")
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )


class CrawlerProxyEndpoint(Base):
    __tablename__ = "crawler_proxy_endpoints"

    endpoint_id = Column(String(36), primary_key=True)
    pool_id = Column(
        String(36),
        ForeignKey("crawler_proxy_pools.pool_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    url_encrypted = Column(Text, nullable=False)
    display_url = Column(String(512), nullable=False)
    enabled = Column(Boolean, nullable=False, default=True)
    failure_count = Column(Integer, nullable=False, default=0)
    circuit_open_until = Column(DateTime(timezone=True), nullable=True)
    expires_at = Column(DateTime, nullable=True)
    last_checked_at = Column(DateTime(timezone=True), nullable=True)
    last_check_ok = Column(Boolean, nullable=True)
    last_error = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)


class CrawlerProxyLease(Base):
    __tablename__ = "crawler_proxy_leases"

    lease_id = Column(String(36), primary_key=True)
    task_id = Column(
        String(36),
        ForeignKey("crawler_tasks.task_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    shard_id = Column(
        String(36),
        ForeignKey("crawler_task_shards.shard_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    account_id = Column(String(36), nullable=True, index=True)
    endpoint_id = Column(
        String(36),
        ForeignKey("crawler_proxy_endpoints.endpoint_id", ondelete="CASCADE"),
        nullable=False,
    )
    leased_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)
    expires_at = Column(DateTime(timezone=True), nullable=False)
    released_at = Column(DateTime(timezone=True), nullable=True)
    failure_count = Column(Integer, nullable=False, default=0)


class CrawlerProxyHealthCheck(Base):
    __tablename__ = "crawler_proxy_health_checks"

    id = Column(Serial, primary_key=True, autoincrement=True)
    endpoint_id = Column(
        String(36),
        ForeignKey("crawler_proxy_endpoints.endpoint_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    ok = Column(Boolean, nullable=False)
    latency_ms = Column(Integer, nullable=True)
    error = Column(Text, nullable=True)
    checked_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)


__all__ = [
    "CrawlerTask",
    "CrawlerTaskShard",
    "CrawlerCheckpoint",
    "CrawlerEvent",
    "CrawlerTaskLog",
    "CrawlerTaskContentMap",
    "CrawlerTaskCommentMap",
    "CrawlerAccount",
    "CrawlerProxyPool",
    "CrawlerProxyEndpoint",
    "CrawlerProxyLease",
    "CrawlerProxyHealthCheck",
]


class RuntimeHeartbeat(Base):
    __tablename__ = "crawler_runtime"
    instance = Column(String(128), primary_key=True)
    role = Column(String(16), nullable=False)
    seen_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    accepting_tasks = Column(Boolean, nullable=False, default=True, server_default="1")
    started_at = Column(DateTime, nullable=True)
    hostname = Column(String(255), nullable=True)
    process_id = Column(Integer, nullable=True)
    environment_json = Column(Text, nullable=True)


class CrawlerRiskEvent(Base):
    __tablename__ = "crawler_account_risk_events"
    event_id = Column(String(36), primary_key=True)
    account_id = Column(String(36), nullable=False, index=True)
    task_id = Column(String(36), nullable=True, index=True)
    shard_id = Column(String(36), nullable=True)
    state = Column(String(32), nullable=False)
    reason = Column(Text, nullable=False)
    evidence_json = Column(Text, nullable=False, default="{}")
    restriction_until = Column(DateTime, nullable=True)
    resolved_at = Column(DateTime, nullable=True)
    resolution = Column(Text, nullable=True)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)


class CrawlerAccountSwitch(Base):
    __tablename__ = "crawler_account_switches"
    task_id = Column(String(36), ForeignKey("crawler_tasks.task_id", ondelete="CASCADE"), primary_key=True)
    request_id = Column(String(36), primary_key=True)
    request_hash = Column(String(64), nullable=False)
    result_json = Column(Text, nullable=False)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)


class CrawlerArtifactCleanup(Base):
    """Durable cleanup outbox survives deletion of its owning task."""

    __tablename__ = "crawler_artifact_cleanup"
    task_id = Column(String(36), primary_key=True)
    cleanup_id = Column(String(36), nullable=False)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
