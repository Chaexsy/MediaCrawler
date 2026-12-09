"""Index of immutable platform responses, whose complete payloads live in shared storage."""
from datetime import datetime
from sqlalchemy import Column, DateTime, Index, Integer, BigInteger, String, Text
from sqlalchemy.orm import declarative_base

Base = declarative_base()


class RawResponse(Base):
    __tablename__ = "crawler_raw_responses"

    response_id = Column(String(36), primary_key=True)
    platform = Column(String(32), nullable=False)
    task_id = Column(String(36), nullable=True)
    shard_id = Column(String(36), nullable=True)
    account_id = Column(String(36), nullable=True)
    run_number = Column(Integer, nullable=True)
    keyword = Column(Text, nullable=True)
    method = Column(String(16), nullable=False)
    endpoint = Column(Text, nullable=False)
    status_code = Column(Integer, nullable=True)
    source_kind = Column(String(32), nullable=False)
    content_type = Column(Text, nullable=True)
    body_size = Column(BigInteger, nullable=False)
    body_sha256 = Column(String(64), nullable=False)
    archive_path = Column(Text, nullable=False)
    archive_encoding = Column(String(32), nullable=False)
    captured_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    __table_args__ = (
        Index("ix_raw_platform_time", "platform", "captured_at"),
        Index("ix_raw_task_time", "task_id", "captured_at"),
    )
