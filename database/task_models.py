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

from sqlalchemy.dialects.mysql import DATETIME, MEDIUMTEXT
from sqlalchemy.orm import declarative_base

Base = declarative_base()
Serial = BigInteger().with_variant(Integer, "sqlite")
RequestTime = DateTime().with_variant(DATETIME(fsp=6), 'mysql')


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
    schedule_times_json = Column(Text)
    min_interval_minutes = Column(Integer)
    schedule_enabled = Column(Boolean)
    schedule_planned_at = Column(DateTime)
    last_round_end = Column(DateTime)
    pending_keywords_json = Column(Text().with_variant(MEDIUMTEXT(), "mysql"))
    next_run_at = Column(DateTime(timezone=True), nullable=True, index=True)
    run_number = Column(Integer, nullable=False, default=0)
    status = Column(String(32), nullable=False, default="draft", index=True)
    control_requested = Column(String(16), nullable=False, default="")
    total_quota = Column(Integer, nullable=True)
    total_comment_quota = Column(Integer, nullable=True)
    request_budget = Column(Integer, nullable=True)
    requests_used = Column(Integer, nullable=False, default=0, server_default="0")
    refresh_used = Column(Integer, nullable=False, default=0, server_default="0")
    round_comments = Column(Integer, nullable=False, default=0, server_default="0")
    last_page_at = Column(DateTime, nullable=True)
    error_code = Column(String(40), nullable=True)
    authorization_until = Column(DateTime, nullable=True)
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


class CrawlerTaskRun(Base):
    __tablename__ = "crawler_task_runs"
    task_id = Column(String(36), ForeignKey("crawler_tasks.task_id", ondelete="CASCADE"), primary_key=True)
    run_number = Column(Integer, primary_key=True)
    started_at = Column(DateTime)
    finished_at = Column(DateTime)
    new_content_count = Column(Integer)
    statistics_complete = Column(Boolean, nullable=False)
    new_comment_count = Column(Integer)
    duplicate_count = Column(Integer)
    incidents_json = Column(Text().with_variant(MEDIUMTEXT(), "mysql"))
    query_snapshot_json = Column(Text().with_variant(MEDIUMTEXT(), "mysql"))
    summary_json = Column(Text().with_variant(MEDIUMTEXT(), "mysql"))
    intake_json = Column(Text)


class CrawlerContentExclusion(Base):
    __tablename__ = 'crawler_content_exclusions'
    platform = Column(String(12), primary_key=True)
    content_id = Column(String(255), primary_key=True)
    source_id = Column(String(36), primary_key=True)
    grant_version = Column(Integer, primary_key=True)
    category = Column(String(32), nullable=False)
    method = Column(String(32), nullable=False)
    text_hash = Column(String(64), nullable=False)
    title_hash = Column(String(64))
    visible_version = Column(String(64))
    revision = Column(Integer, nullable=False)
    decided_at = Column(DateTime, nullable=False)
    expires_at = Column(DateTime, nullable=False, index=True)


class CrawlerIntakeReview(Base):
    __tablename__ = 'crawler_intake_reviews'
    review_key = Column(String(64), primary_key=True)
    task_id = Column(String(36), nullable=False)
    run_number = Column(Integer, nullable=False)
    platform = Column(String(12), nullable=False)
    content_id = Column(String(255), nullable=False)
    payload = Column(Text)
    state = Column(String(12), nullable=False)
    claim_token = Column(String(36))
    lease_until = Column(DateTime)
    deadline = Column(DateTime, nullable=False)
    expires_at = Column(DateTime, nullable=False, index=True)
    category = Column(String(32))
    reason = Column(String(64))
    __table_args__ = (Index('ix_intake_waiting', 'state', 'deadline'),)


class ContentSource(Base):
    __tablename__ = 'crawler_content_sources'
    platform = Column(String(8), primary_key=True)
    business_id = Column(String(255), primary_key=True)
    channel = Column(String(16), primary_key=True)
    first_seen_at = Column(DateTime, nullable=False)
    last_seen_at = Column(DateTime, nullable=False)
    keywords = Column(Text, nullable=False, default='[]')
    conflicts = Column(Text, nullable=False, default='[]')


class WorkbuddyObservation(Base):
    __tablename__ = 'crawler_workbuddy_observations'
    fingerprint = Column(String(64), primary_key=True)
    platform = Column(String(8), nullable=False)
    business_id = Column(String(255))
    discovery_date = Column(String(10), nullable=False)
    clue_id = Column(String(128), nullable=False)
    observed_at = Column(DateTime, nullable=False)
    raw_encrypted = Column(Text().with_variant(MEDIUMTEXT(), 'mysql'))
    deleted = Column(Boolean, nullable=False, default=False)
    __table_args__ = (Index('ix_workbuddy_observations_post', 'platform', 'business_id', 'observed_at'),)


class WorkbuddyRun(Base):
    __tablename__ = 'crawler_workbuddy_runs'
    batch = Column(String(36), primary_key=True)
    mode = Column(String(12), nullable=False)
    start_day = Column(String(10))
    end_day = Column(String(10))
    status = Column(String(16), nullable=False, index=True, default='queued')
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    started_at = Column(DateTime)
    finished_at = Column(DateTime)
    lease = Column(String(36))
    lease_until = Column(DateTime)
    total = Column(Integer, nullable=False, default=0)
    stats = Column(Text, nullable=False, default='{}')
    errors = Column(Text, nullable=False, default='[]')


class WorkbuddyJob(Base):
    __tablename__ = 'crawler_workbuddy_jobs'
    batch = Column(String(36), primary_key=True)
    fingerprint = Column(String(64), primary_key=True)
    status = Column(String(16), nullable=False)
    result_id = Column(BigInteger)
    platform = Column(String(8))
    outcome = Column(String(16))
    error = Column(String(255))


class WorkbuddyMedia(Base):
    __tablename__ = 'crawler_workbuddy_media'
    platform = Column(String(8), primary_key=True)
    result_id = Column(BigInteger, primary_key=True)
    sha256 = Column(String(64), primary_key=True)
    role = Column(String(16), primary_key=True)
    object_key = Column(String(160), nullable=False)
    size = Column(BigInteger, nullable=False)
    ready = Column(Boolean, nullable=False, default=False)


class PCControl(Base):
    __tablename__ = "crawler_pc_controls"
    request_id = Column(String(36), primary_key=True)
    action = Column(String(8), nullable=False)
    expected_version = Column(String(80), nullable=False)
    affected_json = Column(Text, nullable=False)
    status = Column(String(16), nullable=False, index=True)
    created_at = Column(DateTime, nullable=False)
    expires_at = Column(DateTime, nullable=False)
    finished_at = Column(DateTime)
    error = Column(String(255))


class CrawlerMediaJob(Base):
    """Only the first insert queues work. Completion removes the encrypted download plan."""
    __tablename__ = "crawler_media_jobs"
    platform = Column(String(8), primary_key=True)
    result_id = Column(BigInteger, primary_key=True)
    task_id = Column(String(36), ForeignKey("crawler_tasks.task_id", ondelete="CASCADE"), nullable=False)
    shard_id = Column(String(36), nullable=False)
    source_id = Column(String(36), nullable=False)
    grant_version = Column(Integer, nullable=False)
    manifest = Column(Text().with_variant(MEDIUMTEXT(), "mysql"), nullable=False)
    __table_args__ = (Index("ix_media_shard", "task_id", "shard_id"),)


class CrawlerMediaObject(Base):
    """One destination for identical image bytes in each platform's private namespace."""
    __tablename__ = "crawler_media_objects"
    platform = Column(String(8), primary_key=True)
    sha256 = Column(String(64), primary_key=True)
    object_key = Column(String(160), nullable=False, unique=True)
    writer_lease = Column(String(36))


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
    last_progress_at = Column(DateTime, nullable=True)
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


class CrawlerServiceWait(Base):
    """Server-specified service outage, independent of account restrictions."""

    __tablename__ = "crawler_service_waits"

    platform = Column(String(32), primary_key=True)
    retry_at = Column(DateTime, nullable=False)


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


class CrawlerQueryHit(Base):
    """A search result can belong to several queries without consuming more quota."""
    __tablename__ = "crawler_query_hits"
    task_id = Column(String(36), primary_key=True)
    run_number = Column(Integer, primary_key=True)
    shard_id = Column(String(36), primary_key=True)
    content_id = Column(String(255), primary_key=True)
    admitted = Column(Boolean, nullable=False, default=False)
    first_hit = Column(Boolean, nullable=False, default=False)
    reused = Column(Boolean, nullable=False, default=False)
    __table_args__ = (Index("ix_hit_task_content", "task_id", "content_id"),)


class CrawlerContentChange(Base):
    """Version evidence belongs to a stable result row, independently of task retention."""
    __tablename__ = "crawler_content_changes"
    platform = Column(String(8), primary_key=True)
    result_id = Column(BigInteger, primary_key=True)
    version = Column(Integer, primary_key=True)
    content_id = Column(String(255), nullable=False)
    task_id = Column(String(36))
    response_id = Column(String(36))
    changed_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    fields_json = Column(Text, nullable=False)
    status = Column(String(16), nullable=False)
    reason = Column(String(500), nullable=False)


class CrawlerTaskCommentMap(Base):
    __tablename__ = "crawler_task_comment_map"

    id = Column(Serial, primary_key=True, autoincrement=True)
    task_id = Column(
        String(36), ForeignKey("crawler_tasks.task_id", ondelete="CASCADE"), nullable=False
    )
    platform = Column(String(32), nullable=False)
    comment_id = Column(String(255), nullable=False)
    content_id = Column(String(255), nullable=True)
    run_number = Column(Integer, nullable=True)
    account_id = Column(String(36), nullable=True, index=True)
    result_table = Column(String(128), nullable=False)
    result_id = Column(String(64), nullable=True)
    shard_id = Column(String(36), nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("task_id", "platform", "comment_id", name="uq_task_comment"),
        Index("ix_comment_run_post", "task_id", "run_number", "content_id"),
    )


class CrawlerAccount(Base):
    __tablename__ = "crawler_accounts"

    account_id = Column(String(36), primary_key=True)
    source_id = Column(String(36), nullable=True, index=True)
    last_business_at = Column(DateTime, nullable=True)
    name = Column(String(255), nullable=False)
    legacy_default = Column(Boolean, nullable=False, default=False, server_default="0")
    nickname = Column(String(255))
    remark = Column(String(120))
    operations_json = Column(Text)
    daily_budget = Column(Integer)
    expires_at = Column(DateTime)
    budget_day = Column(String(10))
    used = Column(Integer, nullable=False, default=0, server_default="0")
    last_login_at = Column(DateTime)
    login_required = Column(Boolean, nullable=False, default=False, server_default="0")
    deleted_at = Column(DateTime)
    cleanup_action = Column(String(12))
    cleanup_id = Column(String(36))
    cleanup_until = Column(DateTime)
    cleanup_error = Column(String(255))
    cleanup_qr_json = Column(Text)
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
    last_request_at = Column(RequestTime, nullable=True)
    last_error = Column(Text, nullable=True)
    created_at = Column(DateTime(timezone=True), nullable=False, default=datetime.utcnow)
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )


class CrawlerSource(Base):
    """Accounting scope for an individual account or an explicit shared policy."""
    __tablename__ = "crawler_sources"
    source_id = Column(String(36), primary_key=True)
    is_personal = Column(Boolean, nullable=False, default=False, server_default="0")
    platform = Column(String(32), nullable=False)
    subject = Column(String(120), nullable=False)
    application = Column(String(120), nullable=False)
    purpose = Column(String(255), nullable=False)
    evidence = Column(String(255), nullable=False)
    retention = Column(String(255), nullable=False)
    display_scope = Column(String(255), nullable=False)
    operations_json = Column(Text, nullable=False)
    expires_at = Column(DateTime)
    enabled = Column(Boolean, nullable=False, default=False)
    daily_budget = Column(Integer)
    budget_day = Column(String(10))
    used = Column(Integer, nullable=False, default=0)
    last_request_at = Column(RequestTime)
    metadata_misses = Column(Integer, nullable=False, default=0)
    version = Column(Integer, nullable=False, default=1)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)
    __table_args__ = (UniqueConstraint("platform", "subject", name="uq_source_subject"),)


class CrawlerRequestUsage(Base):
    """Small daily aggregates survive task deletion and budget resets."""
    __tablename__ = "crawler_request_usage"
    day = Column(String(10), primary_key=True)
    source_id = Column(String(36), primary_key=True)
    task_id = Column(String(36), primary_key=True)
    run_number = Column(Integer, primary_key=True)
    shard_id = Column(String(36), primary_key=True)
    account_id = Column(String(36), primary_key=True)
    purpose = Column(String(32), primary_key=True)
    attempts = Column(Integer, nullable=False, default=0)
    responses = Column(Integer, nullable=False, default=0)
    reviews = Column(Integer, nullable=False, default=0)
    would_skip = Column(Integer, nullable=False, default=0)
    skipped = Column(Integer, nullable=False, default=0)
    matched = Column(Integer, nullable=False, default=0)
    new_place = Column(Integer, nullable=False, default=0)
    ip_only = Column(Integer, nullable=False, default=0)
    no_gain = Column(Integer, nullable=False, default=0)
    unmatched = Column(Integer, nullable=False, default=0, server_default='0')
    parse_errors = Column(Integer, nullable=False, default=0, server_default='0')
    network_errors = Column(Integer, nullable=False, default=0, server_default='0')
    __table_args__ = (Index("ix_usage_task_run", "task_id", "run_number"),)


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
    review_count = Column(Integer, nullable=False, default=0, server_default="0")
    last_review_at = Column(DateTime)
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
