# -*- coding: utf-8 -*-
"""Public schemas for the persistent multi-task crawler API."""

from __future__ import annotations

from enum import Enum
import os
from datetime import datetime
from uuid import UUID
from typing import Any, Optional, Literal
from pydantic import ConfigDict, BaseModel, Field, StrictInt, field_validator, model_validator

from .crawler import (
    MAX_API_LIMIT_COUNT,
    CrawlerTypeEnum,
    LoginTypeEnum,
    PlatformEnum,
    SaveDataOptionEnum,
)


class TaskStatus(str, Enum):
    DRAFT = "draft"
    QUEUED = "queued"
    RUNNING = "running"
    AWAITING_LOGIN = "awaiting_login"
    PAUSING = "pausing"
    PAUSED = "paused"
    STOPPING = "stopping"
    STOPPED = "stopped"
    COMPLETED = "completed"
    FAILED = "failed"
    INTERRUPTED = "interrupted"
    ARCHIVED = "archived"


class RecoveryPolicy(str, Enum):
    AUTO = "auto"
    MANUAL = "manual"


class KeywordPreview(BaseModel):
    model_config = ConfigDict(extra='forbid')
    keyword_groups: list[dict] = Field(min_length=1, max_length=100)
    keyword_operator: Literal['any', 'all'] = 'any'
    rotation_groups: list[list[StrictInt]] = Field(default_factory=list, max_length=50)

    def preview(self):
        from config.task_filters import keyword_plan, validate_filters
        filters = self.model_dump(exclude={'rotation_groups'})
        validate_filters('search', filters)
        return keyword_plan(filters, self.rotation_groups)


class ScheduleAction(BaseModel):
    model_config = ConfigDict(extra='forbid')
    enabled: bool = Field(strict=True)
    expected_fingerprint: str = Field(min_length=64, max_length=64)


class TaskCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(default="未命名采集任务", min_length=1, max_length=255)
    platform: PlatformEnum
    crawler_type: CrawlerTypeEnum = CrawlerTypeEnum.SEARCH
    login_type: LoginTypeEnum = LoginTypeEnum.QRCODE
    targets: list[str] = Field(default_factory=list, max_length=1000)
    keywords: list[str] = Field(default_factory=list, max_length=1000)
    specified_ids: list[str] = Field(default_factory=list, max_length=1000)
    creator_ids: list[str] = Field(default_factory=list, max_length=1000)
    account_ids: list[str] = Field(default_factory=list, max_length=100)
    proxy_pool_id: Optional[str] = None
    filters: dict[str, Any] = Field(default_factory=dict)
    content_limit: Optional[int] = Field(default=None, ge=1, le=MAX_API_LIMIT_COUNT)
    comment_limit: Optional[int] = Field(default=None, ge=1, le=MAX_API_LIMIT_COUNT)
    comment_per_post: Optional[int] = Field(default=20, ge=1, le=MAX_API_LIMIT_COUNT, strict=True)
    comment_per_round: Optional[int] = Field(default=None, ge=1, le=MAX_API_LIMIT_COUNT, strict=True)
    savings_mode: Literal["observe", "apply"] = "observe"
    refresh_budget: int = Field(default=0, ge=0, le=100, strict=True)
    enable_comments: bool = True
    enable_sub_comments: bool = False
    enable_media: bool = False
    start_page: int = Field(default=1, ge=1)
    request_interval: float = Field(default=5.0, ge=2, le=3600)
    exclude_irrelevant: bool = False
    enable_metadata: bool = True
    request_budget: Optional[int] = Field(default=None, ge=1, le=1_000_000, strict=True)
    authorization_until: Optional[datetime] = None

    @field_validator("authorization_until")
    @classmethod
    def authorization_timezone(cls, value):
        if value is not None and value.utcoffset() is None:
            raise ValueError("授权截止时间需要指定时区")
        return value

    headless: bool = False
    save_option: SaveDataOptionEnum = Field(
        default_factory=lambda: SaveDataOptionEnum(
            os.getenv("MEDIACRAWLER_TASK_DB_OPTION", "sqlite")
        )
    )
    recovery_policy: RecoveryPolicy = RecoveryPolicy.AUTO
    schedule_interval_minutes: Optional[int] = Field(default=None, ge=5, le=525600, strict=True)
    schedule_mode: Optional[Literal['manual', 'interval', 'daily']] = None
    schedule_times: list[str] = Field(default_factory=list, max_length=1440)
    min_interval_minutes: Optional[int] = Field(default=None, ge=5, le=525600, strict=True)
    rotation_groups: Optional[list[list[StrictInt]]] = Field(default=None, max_length=50)
    storage: dict[str, Any] = Field(default_factory=dict)

    @field_validator(
        "targets", "keywords", "specified_ids", "creator_ids", "account_ids", mode="before"
    )
    @classmethod
    def normalize_list(cls, value: Any) -> list[str]:
        if value is None:
            return []
        if isinstance(value, str):
            return [
                item.strip() for item in value.replace("，", ",").split(",") if item.strip()
            ]
        return [str(item).strip() for item in value if str(item).strip()]

    @model_validator(mode="after")
    def validate_targets(self) -> "TaskCreateRequest":
        from config.capabilities import validate_config
        from config.task_filters import keyword_plan
        import re

        if self.schedule_mode == 'daily' or self.schedule_times:
            if self.schedule_mode not in (None, 'daily') or not self.schedule_times or self.schedule_interval_minutes:
                raise ValueError('每日计划需要至少一个开始时间，不能同时设置固定周期')
            if any(not re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]', t) for t in self.schedule_times):
                raise ValueError('每日开始时间须为北京时间 HH:MM')
            self.schedule_times = sorted(set(self.schedule_times))
            self.schedule_mode = 'daily'
            self.min_interval_minutes = self.min_interval_minutes or 60
        elif self.min_interval_minutes or (self.schedule_mode == 'interval' and not self.schedule_interval_minutes) or (
            self.schedule_mode == 'manual' and self.schedule_interval_minutes
        ):
            raise ValueError('请核对运行方式和间隔')

        validate_config(
            self.platform.value, self.crawler_type.value, self.filters, self.enable_media
        )
        if self.rotation_groups:
            if self.platform.value not in ('xhs', 'dy', 'wb') or not self.filters.get('keyword_groups'):
                raise ValueError('轮换需要三平台关键词搜索分组')
            keyword_plan(self.filters, self.rotation_groups)
        if groups := self.filters.get("keyword_groups"):
            self.targets = list(
                dict.fromkeys(term for group in groups for term in group["terms"])
            )
            self.keywords = []
        if self.crawler_type == CrawlerTypeEnum.SEARCH and not (self.targets or self.keywords):
            raise ValueError("search task requires targets or keywords")
        if self.crawler_type == CrawlerTypeEnum.DETAIL and not (
            self.targets or self.specified_ids
        ):
            raise ValueError("detail task requires targets or specified_ids")
        if self.crawler_type == CrawlerTypeEnum.CREATOR and not (
            self.targets or self.creator_ids
        ):
            raise ValueError("creator task requires targets or creator_ids")
        if self.enable_sub_comments and not self.enable_comments:
            raise ValueError("enable_sub_comments requires enable_comments")
        if self.login_type == LoginTypeEnum.PHONE:
            raise ValueError("任务支持扫码或 Cookie 登录")
        if self.storage:
            raise ValueError("存储配置请通过 save_option 指定")
        for target in self.targets or self.keywords or self.specified_ids or self.creator_ids:
            if len(target) > 2048 or any(ch in target for ch in "\r\n\x00,"):
                raise ValueError("目标过长或含有分隔符")
        if (
            self.filters.get("keyword_operator") == "all"
            and not self.filters.get("keyword_groups")
            and len(" ".join(self.targets or self.keywords)) > 2048
        ):
            raise ValueError("且规则组合后的关键词限 2048 字")
        return self


class TaskUpdateRequest(TaskCreateRequest):
    expected_fingerprint: str = Field(min_length=64, max_length=64)


class TaskPolicyPatch(BaseModel):
    model_config = ConfigDict(extra='forbid')
    expected_fingerprint: str = Field(min_length=64, max_length=64)
    request_interval: float = Field(default=5, ge=2, le=3600)
    enable_metadata: bool = True
    exclude_irrelevant: bool = False


class AccountSelection(BaseModel):
    model_config = ConfigDict(extra="forbid")
    account_id: str = Field(min_length=1, max_length=36)
    request_id: UUID
    expected_fingerprint: str = Field(min_length=64, max_length=64)
    expected_checkpoint_version: int = Field(ge=0)


class AssignAccountRequest(AccountSelection):
    mode: Literal["assign"]
    expected_account_name: str = Field(min_length=1, max_length=255)


class SwitchAccountRequest(AccountSelection):
    force_qr: bool = False


class LeadReviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    version: int = Field(ge=0, strict=True)
    status: Literal["pending", "verified", "resolved", "dismissed", "withdrawn"]
    reason: str = Field(min_length=1, max_length=500)


class RiskReviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["register", "clear"]
    event_id: Optional[str] = Field(default=None, min_length=1, max_length=36)
    state: Literal["restricted", "access_check", "login_expired", "rate_limited", "verification"] = "restricted"
    note: str = Field(min_length=1, max_length=1000)
    restriction_until: Optional[datetime] = None

    @field_validator("restriction_until")
    @classmethod
    def timezone_required(cls, value):
        if value and value.tzinfo is None:
            raise ValueError("限制期限必须包含时区")
        return value


class SourceRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    platform: Literal["xhs", "dy", "wb"]
    subject: str = Field(min_length=1, max_length=120)
    application: str = Field(min_length=1, max_length=120)
    purpose: str = Field(min_length=1, max_length=255)
    evidence: str = Field(min_length=1, max_length=255)
    retention: str = Field(min_length=1, max_length=255)
    display_scope: str = Field(min_length=1, max_length=255)
    operations: list[Literal["login", "search", "detail", "creator", "comments", "sub_comments",
                             "metadata", "media", "schedule"]] = Field(min_length=1, max_length=9)
    account_ids: list[UUID] = Field(max_length=500)
    expires_at: datetime
    enabled: bool = False
    daily_budget: int = Field(ge=1, le=100_000_000, strict=True)
    version: Optional[int] = Field(default=None, ge=1)
    reset_metadata: bool = False

    @model_validator(mode="after")
    def check_scope(self):
        if self.expires_at.utcoffset() is None:
            raise ValueError("授权到期时间需要时区")
        if "sub_comments" in self.operations and "comments" not in self.operations:
            raise ValueError("回复需要评论授权")
        if "metadata" in self.operations and self.platform != "xhs":
            raise ValueError("地点补查仅适用于小红书")
        return self


class TaskActionRequest(BaseModel):
    reason: Optional[str] = Field(default=None, max_length=500)


class TaskResponse(BaseModel):
    task_id: str
    name: str
    platform: str
    crawler_type: str
    login_type: str
    purpose: str
    shards: list[dict[str, Any]] = Field(default_factory=list)
    retry_count: int = 0
    risk_blocked: bool = False
    risk_events: list[dict[str, Any]] = Field(default_factory=list)
    config_fingerprint: str
    current_proxy_lease_id: Optional[str] = None
    status: TaskStatus
    targets: list[str] = Field(default_factory=list)
    filters: dict[str, Any] = Field(default_factory=dict)
    account_ids: list[str] = Field(default_factory=list)
    proxy_pool_id: Optional[str] = None
    save_option: str
    storage: dict[str, Any]
    effective_request_interval: Optional[float] = None
    recovery_policy: str
    schedule_interval_minutes: Optional[int] = None
    schedule_mode: str = 'manual'
    schedule_times: list[str] = Field(default_factory=list)
    min_interval_minutes: Optional[int] = None
    schedule_enabled: bool = False
    schedule_planned_at: Optional[str] = None
    earliest_run_at: Optional[str] = None
    last_round_end: Optional[str] = None
    pending_keywords: Optional[dict[str, Any]] = None
    next_run_at: Optional[str] = None
    run_number: int = 0
    request_budget: Optional[int] = None
    requests_used: int = 0
    statistics_complete: Optional[bool] = None
    refresh_used: int = 0
    round_comments: int = 0
    error_code: Optional[str] = None
    last_page_at: Optional[str] = None
    source_block: Optional[str] = None
    authorization_until: Optional[str] = None
    total_quota: Optional[int] = None
    total_comment_quota: Optional[int] = None
    content_count: int = 0
    comment_count: int = 0
    stored_content_count: int = 0
    stored_comment_count: int = 0
    unassigned_stored_content_count: int = 0
    unassigned_stored_comment_count: int = 0
    failure_count: int = 0
    duplicate_count: int = 0
    current_target: Optional[str] = None
    current_page: int = 1
    current_offset: int = 0
    current_cursor: Optional[str] = None
    current_since_id: Optional[str] = None
    current_search_id: Optional[str] = None
    current_account_id: Optional[str] = None
    current_worker_id: Optional[str] = None
    heartbeat_at: Optional[str] = None
    checkpoint_version: int = 0
    last_error: Optional[str] = None
    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    created_at: str
    updated_at: str


class TaskLogResponse(BaseModel):
    id: int
    task_id: str
    shard_id: Optional[str] = None
    level: str
    message: str
    created_at: str


class TaskResultResponse(BaseModel):
    task_id: str
    platform: str
    content_id: Optional[str] = None
    comment_id: Optional[str] = None
    result_table: str
    result_id: Optional[str] = None
    created_at: str


class CapabilityField(BaseModel):
    key: str
    label: str
    values: list[dict[str, str]] = Field(default_factory=list)
    supported: bool = True


class PlatformCapability(BaseModel):
    platform: str
    label: str
    account_operations: dict[str, str]
    operation_dependencies: dict[str, list[str]]
    crawler_types: list[str]
    fields: list[CapabilityField]


class AccountSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: Optional[str] = Field(default=None, min_length=1, max_length=255)
    remark: Optional[str] = Field(default=None, max_length=120)
    operations: Optional[list[Literal["search", "creator", "detail", "comments", "sub_comments",
                                      "metadata", "media", "schedule"]]] = Field(default=None, max_length=8)
    daily_budget: Optional[int] = Field(default=None, ge=1, le=100_000_000, strict=True)
    expires_at: Optional[datetime] = None

    @field_validator("expires_at")
    @classmethod
    def check_timezone(cls, value):
        if value is not None and value.utcoffset() is None:
            raise ValueError("账号有效期需要时区")
        return value


class AccountCreateRequest(AccountSettings):
    platform: PlatformEnum
    login_type: LoginTypeEnum = LoginTypeEnum.QRCODE
    cookies: Optional[str] = None


class AccountUpdateRequest(AccountSettings):
    login_type: Optional[LoginTypeEnum] = None
    cookies: Optional[str] = None
    needs_attention: Optional[bool] = None


class AccountResponse(BaseModel):
    account_id: str
    metadata_misses: int = 0
    metadata_paused: bool = False
    metadata_shared: bool = False
    source_id: Optional[str] = None
    last_business_at: Optional[str] = None
    name: str
    nickname: Optional[str] = None
    remark: Optional[str] = None
    operations: list[str] = Field(default_factory=list)
    available_operations: list[str] = Field(default_factory=list)
    daily_budget: Optional[int] = None
    expires_at: Optional[str] = None
    last_login_at: Optional[str] = None
    deleted_at: Optional[str] = None
    cleanup_action: Optional[str] = None
    cleanup_error: Optional[str] = None
    login_required: bool = False
    bound_tasks: list[dict] = Field(default_factory=list)
    platform: str
    login_type: str
    login_status: str
    profile_path: str
    last_verified_at: Optional[str] = None
    failure_count: int = 0
    needs_attention: bool = False
    risk_state: str = "clear"
    risk_reason: Optional[str] = None
    cooldown_until: Optional[str] = None
    restriction_until: Optional[str] = None
    risk_updated_at: Optional[str] = None
    busy: bool = False
    active_session_id: Optional[str] = None
    last_error: Optional[str] = None
    created_at: str
    updated_at: str


class ProxyEndpointInput(BaseModel):
    url: str = Field(min_length=5, max_length=1024)


class ProxyPoolCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    provider: Literal["static", "kuaidaili", "wandouhttp"] = "static"
    endpoints: list[ProxyEndpointInput] = Field(default_factory=list)


class ProxyPoolUpdateRequest(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=255)
    enabled: Optional[bool] = None
    endpoints: Optional[list[ProxyEndpointInput]] = None


class ProxyPoolResponse(BaseModel):
    pool_id: str
    name: str
    provider: str
    enabled: bool
    endpoint_count: int = 0
    healthy_endpoint_count: int = 0
    created_at: str
    updated_at: str


class ProxyEndpointResponse(BaseModel):
    endpoint_id: str
    pool_id: str
    display_url: str
    enabled: bool
    failure_count: int
    circuit_open_until: Optional[str] = None
    last_checked_at: Optional[str] = None
    last_check_ok: Optional[bool] = None
    last_error: Optional[str] = None


class TaskListResponse(BaseModel):
    items: list[TaskResponse]
    total: int
    limit: int
    offset: int


class RecordSelectionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    platform: Literal["xhs", "dy", "tieba", "wb"]
    kind: Literal["content", "comments"]
    record_ids: list[int] = Field(min_length=1, max_length=500)
    task_id: Optional[str] = None

    @field_validator("record_ids")
    @classmethod
    def valid_ids(cls, values):
        if any(value <= 0 for value in values):
            raise ValueError("记录编号必须为正整数")
        return list(dict.fromkeys(values))


class RecordDeleteRequest(RecordSelectionRequest):
    confirmation: str = Field(min_length=64, max_length=64)
