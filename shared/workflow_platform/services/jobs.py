from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import Select, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from workflow_platform.enums import FailureCode, JobStatus, WorkerStatus
from workflow_platform.metrics import JOB_COMPLETIONS, JOB_RETRIES, JOB_SUBMISSIONS, QUEUE_DEPTH, WORKER_UTILIZATION
from workflow_platform.models import DeadLetterRun, JobRun, RunArtifact, RunLog, RunStateTransition, WorkerNode
from workflow_platform.schemas import JobSubmissionRequest


TERMINAL_STATUSES = {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.TIMED_OUT, JobStatus.CANCELLED}


async def log_transition(
    session: AsyncSession,
    run: JobRun,
    to_status: JobStatus,
    reason: str | None = None,
) -> None:
    from_status = run.status
    run.status = to_status
    session.add(
        RunStateTransition(
            run_id=run.id,
            from_status=from_status,
            to_status=to_status,
            reason=reason,
        )
    )


async def append_log(session: AsyncSession, run_id: str, level: str, message: str, source: str) -> None:
    session.add(RunLog(run_id=run_id, level=level, message=message, source=source))


async def create_job_run(session: AsyncSession, payload: JobSubmissionRequest, submitted_by: str) -> JobRun:
    run = JobRun(
        template_name=payload.template_name,
        priority=payload.priority,
        status=JobStatus.QUEUED,
        submitted_by=submitted_by,
        timeout_sec=payload.timeout_sec,
        max_retries=payload.max_retries,
        target_capabilities=payload.target_capabilities,
        params=payload.params,
        dispatch_reason="Awaiting scheduler dispatch.",
    )
    session.add(run)
    await session.flush()
    session.add(RunStateTransition(run_id=run.id, from_status=None, to_status=JobStatus.QUEUED, reason="Job submitted"))
    await append_log(session, run.id, "INFO", "Job accepted by control plane.", "api")
    JOB_SUBMISSIONS.inc()
    return run


async def get_job_run(session: AsyncSession, run_id: str) -> JobRun | None:
    stmt = (
        select(JobRun)
        .options(selectinload(JobRun.logs), selectinload(JobRun.artifacts), selectinload(JobRun.transitions))
        .where(JobRun.id == run_id)
    )
    result = await session.execute(stmt)
    return result.scalar_one_or_none()


def is_terminal(status: JobStatus | str) -> bool:
    return status in TERMINAL_STATUSES


async def list_run_logs(session: AsyncSession, run_id: str) -> list[RunLog]:
    result = await session.execute(select(RunLog).where(RunLog.run_id == run_id).order_by(RunLog.timestamp.asc()))
    return list(result.scalars())


async def list_run_artifacts(session: AsyncSession, run_id: str) -> list[RunArtifact]:
    result = await session.execute(select(RunArtifact).where(RunArtifact.run_id == run_id))
    return list(result.scalars())


async def cancel_run(session: AsyncSession, run: JobRun) -> JobRun:
    if run.status in TERMINAL_STATUSES:
        return run
    await log_transition(session, run, JobStatus.CANCELLED, "Cancellation requested by operator")
    run.finished_at = datetime.now(timezone.utc)
    run.error_code = FailureCode.CANCELLED
    run.error_message = "Cancelled by operator."
    await append_log(session, run.id, "WARNING", "Run cancelled by operator.", "api")
    JOB_COMPLETIONS.labels(status=JobStatus.CANCELLED).inc()
    return run


async def retry_run(session: AsyncSession, run: JobRun) -> JobRun:
    if run.status not in {JobStatus.FAILED, JobStatus.TIMED_OUT, JobStatus.CANCELLED}:
        return run
    run.retry_count += 1
    run.finished_at = None
    run.started_at = None
    run.assigned_worker_id = None
    run.result_payload = {}
    run.error_code = FailureCode.NONE
    run.error_message = None
    run.retryable_failure = False
    run.dispatch_reason = "Retry requested by operator."
    await log_transition(session, run, JobStatus.QUEUED, "Operator retry")
    await append_log(session, run.id, "INFO", "Run re-queued by operator.", "api")
    JOB_RETRIES.inc()
    return run


def worker_matches(required: dict[str, Any], capabilities: dict[str, Any]) -> bool:
    return all(capabilities.get(key) == value for key, value in required.items())


async def pending_runs_query() -> Select[tuple[JobRun]]:
    return select(JobRun).where(JobRun.status == JobStatus.QUEUED).order_by(JobRun.priority.desc(), JobRun.created_at.asc())


async def dispatchable_workers(session: AsyncSession) -> list[WorkerNode]:
    result = await session.execute(
        select(WorkerNode)
        .where(WorkerNode.status.in_([WorkerStatus.IDLE, WorkerStatus.BUSY]))
        .order_by(WorkerNode.current_load.asc(), WorkerNode.concurrency_limit.desc(), WorkerNode.id.asc())
    )
    workers = list(result.scalars())
    if workers:
        avg = sum(worker.current_load / max(worker.concurrency_limit, 1) for worker in workers) / len(workers)
        WORKER_UTILIZATION.set(avg)
    else:
        WORKER_UTILIZATION.set(0)
    return workers


async def refresh_queue_depth(session: AsyncSession) -> None:
    queued = await session.scalar(select(func.count()).select_from(JobRun).where(JobRun.status == JobStatus.QUEUED))
    QUEUE_DEPTH.set(queued or 0)


async def record_artifact(session: AsyncSession, run_id: str, artifact_type: str, payload: str) -> None:
    checksum = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    session.add(
        RunArtifact(
            run_id=run_id,
            artifact_type=artifact_type,
            path_or_blob_ref=payload,
            checksum=checksum,
        )
    )


async def mark_terminal_failure(
    session: AsyncSession,
    run: JobRun,
    status: JobStatus,
    failure_code: FailureCode,
    failure_message: str,
    retryable: bool,
) -> None:
    run.error_code = failure_code
    run.error_message = failure_message
    run.retryable_failure = retryable
    run.finished_at = datetime.now(timezone.utc)
    await log_transition(session, run, status, failure_message)
    await append_log(session, run.id, "ERROR", failure_message, "worker")
    JOB_COMPLETIONS.labels(status=status).inc()
    if run.retry_count >= run.max_retries:
        session.add(
            DeadLetterRun(
                run_id=run.id,
                failure_code=failure_code,
                failure_message=failure_message,
            )
        )
