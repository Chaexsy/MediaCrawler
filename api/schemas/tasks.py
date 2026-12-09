# -*- coding: utf-8 -*-
"""Public schemas for the persistent multi-task crawler API."""

from __future__ import annotations

from enum import Enum
import os
from datetime import datetime
from uuid import UUID
from typing import Any, Optional, Literal
from pydantic import ConfigDict, BaseModel, Field, field_validator, model_validator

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


class RecoveryPolicy(str, Enum):
    AUTO = "auto"
    MANUAL = "manual"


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
    enable_comments: bool = True
    enable_sub_comments: bool = False
    enable_media: bool = False
    start_page: int = Field(default=1, ge=1)
    request_interval: float = Field(default=5.0, ge=0.1, le=3600)
    headless: bool = False
    save_option: SaveDataOptionEnum = Field(
        default_factory=lambda: SaveDataOptionEnum(
            os.getenv("MEDIACRAWLER_TASK_DB_OPTION", "sqlite")
        )
    )
    recovery_policy: RecoveryPolicy = RecoveryPolicy.AUTO
    schedule_interval_minutes: Optional[int] = Field(default=None, ge=5, le=525600, strict=True)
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

        validate_config(
            self.platform.value, self.crawler_type.value, self.filters, self.enable_media
        )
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


class SwitchAccountRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    account_id: str = Field(min_length=1, max_length=36)
    request_id: UUID
    expected_fingerprint: str = Field(min_length=64, max_length=64)
    expected_checkpoint_version: int = Field(ge=0)


class RiskReviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["register", "clear"]
    state: Literal["restricted", "access_check", "login_expired", "rate_limited", "verification"] = "restricted"
    note: str = Field(min_length=1, max_length=1000)
    restriction_until: Optional[datetime] = None

    @field_validator("restriction_until")
    @classmethod
    def timezone_required(cls, value):
        if value and value.tzinfo is None:
            raise ValueError("限制期限必须包含时区")
        return value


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
    recovery_policy: str
    schedule_interval_minutes: Optional[int] = None
    next_run_at: Optional[str] = None
    run_number: int = 0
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
    crawler_types: list[str]
    fields: list[CapabilityField]


class AccountCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    platform: PlatformEnum
    login_type: LoginTypeEnum = LoginTypeEnum.QRCODE
    cookies: Optional[str] = None


class AccountUpdateRequest(BaseModel):
    name: Optional[str] = Field(default=None, min_length=1, max_length=255)
    login_type: Optional[LoginTypeEnum] = None
    cookies: Optional[str] = None
    needs_attention: Optional[bool] = None


class AccountResponse(BaseModel):
    account_id: str
    name: str
    platform: str
    login_type: str
    login_status: str
    profile_path: str
    last_verified_at: Optional[str] = None
    failure_count: int = 0
    needs_attention: bool = False
    risk_state: str = "clear"
    risk_reason: Optional[str] = None
    restriction_until: Optional[str] = None
    risk_updated_at: Optional[str] = None
    busy: bool = False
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
