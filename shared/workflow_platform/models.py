from __future__ import annotations

from datetime import datetime
from typing import Any, Optional
from uuid import uuid4

from sqlalchemy import JSON, Boolean, DateTime, ForeignKey, Integer, String, Text, func
from sqlalchemy.orm import Mapped, mapped_column, relationship

from workflow_platform.db import Base
from workflow_platform.enums import FailureCode, JobStatus, WorkerStatus


def _uuid() -> str:
    return str(uuid4())


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )


class JobTemplate(TimestampMixin, Base):
    __tablename__ = "job_templates"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid)
    name: Mapped[str] = mapped_column(String(255), unique=True, nullable=False)
    command: Mapped[str] = mapped_column(Text, nullable=False)
    default_timeout_sec: Mapped[int] = mapped_column(Integer, default=600, nullable=False)
    default_retries: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    required_capabilities: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict, nullable=False)
    created_by: Mapped[str] = mapped_column(String(255), default="system", nullable=False)

    runs: Mapped[list["JobRun"]] = relationship(back_populates="template")


class JobRun(TimestampMixin, Base):
    __tablename__ = "job_runs"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid)
    template_id: Mapped[Optional[str]] = mapped_column(ForeignKey("job_templates.id"), nullable=True)
    template_name: Mapped[str] = mapped_column(String(255), nullable=False)
    priority: Mapped[int] = mapped_column(Integer, default=5, nullable=False)
    status: Mapped[JobStatus] = mapped_column(String(32), default=JobStatus.QUEUED, nullable=False)
    submitted_by: Mapped[str] = mapped_column(String(255), default="anonymous", nullable=False)
    correlation_id: Mapped[str] = mapped_column(String(64), default=_uuid, nullable=False, index=True)
    timeout_sec: Mapped[int] = mapped_column(Integer, default=600, nullable=False)
    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    max_retries: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    target_capabilities: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict, nullable=False)
    params: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict, nullable=False)
    result_payload: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict, nullable=False)
    dispatch_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    error_code: Mapped[str] = mapped_column(String(64), default=FailureCode.NONE, nullable=False)
    error_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    retryable_failure: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    assigned_worker_id: Mapped[Optional[str]] = mapped_column(ForeignKey("worker_nodes.id"), nullable=True)

    template: Mapped[Optional[JobTemplate]] = relationship(back_populates="runs")
    worker: Mapped[Optional["WorkerNode"]] = relationship(back_populates="runs")
    logs: Mapped[list["RunLog"]] = relationship(back_populates="run", cascade="all, delete-orphan")
    artifacts: Mapped[list["RunArtifact"]] = relationship(back_populates="run", cascade="all, delete-orphan")
    transitions: Mapped[list["RunStateTransition"]] = relationship(back_populates="run", cascade="all, delete-orphan")
    dead_letter: Mapped[Optional["DeadLetterRun"]] = relationship(back_populates="run", cascade="all, delete-orphan")


class WorkerNode(TimestampMixin, Base):
    __tablename__ = "worker_nodes"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    hostname: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[WorkerStatus] = mapped_column(String(32), default=WorkerStatus.IDLE, nullable=False)
    capabilities: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict, nullable=False)
    concurrency_limit: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    current_load: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    last_heartbeat_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)

    runs: Mapped[list[JobRun]] = relationship(back_populates="worker")


class RunLog(Base):
    __tablename__ = "run_logs"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid)
    run_id: Mapped[str] = mapped_column(ForeignKey("job_runs.id"), nullable=False, index=True)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    level: Mapped[str] = mapped_column(String(32), nullable=False)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    source: Mapped[str] = mapped_column(String(64), nullable=False)

    run: Mapped[JobRun] = relationship(back_populates="logs")


class RunArtifact(Base):
    __tablename__ = "run_artifacts"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid)
    run_id: Mapped[str] = mapped_column(ForeignKey("job_runs.id"), nullable=False, index=True)
    artifact_type: Mapped[str] = mapped_column(String(64), nullable=False)
    path_or_blob_ref: Mapped[str] = mapped_column(Text, nullable=False)
    checksum: Mapped[str] = mapped_column(String(128), nullable=False)

    run: Mapped[JobRun] = relationship(back_populates="artifacts")


class RunStateTransition(Base):
    __tablename__ = "run_state_transitions"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid)
    run_id: Mapped[str] = mapped_column(ForeignKey("job_runs.id"), nullable=False, index=True)
    from_status: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    to_status: Mapped[str] = mapped_column(String(32), nullable=False)
    reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    run: Mapped[JobRun] = relationship(back_populates="transitions")


class DeadLetterRun(Base):
    __tablename__ = "dead_letter_runs"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_uuid)
    run_id: Mapped[str] = mapped_column(ForeignKey("job_runs.id"), nullable=False, unique=True)
    failure_code: Mapped[str] = mapped_column(String(64), nullable=False)
    failure_message: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    run: Mapped[JobRun] = relationship(back_populates="dead_letter")
