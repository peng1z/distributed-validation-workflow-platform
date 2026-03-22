from __future__ import annotations

from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field

from workflow_platform.enums import JobStatus, WorkerStatus


class JobSubmissionRequest(BaseModel):
    template_name: str
    priority: int = Field(default=5, ge=0, le=10)
    timeout_sec: int = Field(default=600, ge=1, le=86400)
    max_retries: int = Field(default=0, ge=0, le=10)
    target_capabilities: dict[str, Any] = Field(default_factory=dict)
    params: dict[str, Any] = Field(default_factory=dict)


class JobResponse(BaseModel):
    id: str
    template_name: str
    priority: int
    status: JobStatus
    submitted_by: str
    timeout_sec: int
    retry_count: int
    max_retries: int
    target_capabilities: dict[str, Any]
    params: dict[str, Any]
    result_payload: dict[str, Any]
    dispatch_reason: Optional[str]
    error_code: str
    error_message: Optional[str]
    retryable_failure: bool
    assigned_worker_id: Optional[str]
    created_at: datetime
    started_at: Optional[datetime]
    finished_at: Optional[datetime]
    correlation_id: str

    model_config = {"from_attributes": True}


class RunLogResponse(BaseModel):
    id: str
    timestamp: datetime
    level: str
    message: str
    source: str

    model_config = {"from_attributes": True}


class RunArtifactResponse(BaseModel):
    id: str
    artifact_type: str
    path_or_blob_ref: str
    checksum: str

    model_config = {"from_attributes": True}


class WorkerHeartbeatRequest(BaseModel):
    worker_id: str
    hostname: str
    capabilities: dict[str, Any] = Field(default_factory=dict)
    concurrency_limit: int = Field(default=1, ge=1, le=32)


class WorkerResponse(BaseModel):
    id: str
    hostname: str
    status: WorkerStatus
    capabilities: dict[str, Any]
    concurrency_limit: int
    current_load: int
    last_heartbeat_at: Optional[datetime]

    model_config = {"from_attributes": True}


class MetricsSummaryResponse(BaseModel):
    queued_runs: int
    running_runs: int
    completed_runs: int
    failed_runs: int
    retrying_runs: int
    worker_count: int
    idle_workers: int
    busy_workers: int
    dispatchable_workers: int
    avg_worker_utilization: float


class AgentPlanRequest(BaseModel):
    objective: str
    priority: int = Field(default=5, ge=0, le=10)
    constraints: dict[str, Any] = Field(default_factory=dict)


class AgentPlanResponse(BaseModel):
    suggested_template_name: str
    target_capabilities: dict[str, Any]
    timeout_sec: int
    max_retries: int
    rationale: list[str]


class AgentRunStatusResponse(BaseModel):
    run_id: str
    lifecycle_state: JobStatus
    terminal: bool
    retryable: bool
    assigned_worker_id: Optional[str]
    last_error_code: str
    last_error_message: Optional[str]
    started_at: Optional[datetime]
    finished_at: Optional[datetime]


class FailureSummaryResponse(BaseModel):
    run_id: str
    status: JobStatus
    failure_code: str
    failure_message: Optional[str]
    retryable: bool
    exhausted_retries: bool
    suggested_action: str
