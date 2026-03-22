from __future__ import annotations

from datetime import datetime, timedelta, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from workflow_platform.enums import FailureCode, JobStatus
from workflow_platform.models import JobRun
from workflow_platform.services.jobs import append_log, log_transition, mark_terminal_failure
from workflow_platform.services.workers import mark_stale_workers, recalculate_worker_load


async def reconcile_stale_workers_and_runs(session: AsyncSession, stale_after_sec: int) -> int:
    stale_workers = await mark_stale_workers(session, stale_after_sec)
    requeued_runs = 0
    for worker in stale_workers:
        result = await session.execute(
            select(JobRun).where(JobRun.assigned_worker_id == worker.id, JobRun.status.in_([JobStatus.DISPATCHED, JobStatus.RUNNING]))
        )
        for run in result.scalars():
            if run.retry_count < run.max_retries:
                run.retry_count += 1
                run.assigned_worker_id = None
                run.started_at = None
                run.dispatch_reason = "Re-queued after stale worker detection."
                run.error_code = FailureCode.STALE_WORKER
                run.error_message = "Assigned worker stopped heartbeating."
                run.retryable_failure = True
                await log_transition(session, run, JobStatus.QUEUED, "Re-queued after stale worker detection.")
                await append_log(session, run.id, "WARNING", "Run re-queued after worker became stale.", "scheduler")
            else:
                await mark_terminal_failure(
                    session,
                    run,
                    JobStatus.FAILED,
                    FailureCode.STALE_WORKER,
                    "Assigned worker became stale and retries are exhausted.",
                    False,
                )
            requeued_runs += 1
        await recalculate_worker_load(session, worker.id, preserve_offline=True)
    return requeued_runs


async def reconcile_overdue_runs(session: AsyncSession) -> int:
    now = datetime.now(timezone.utc)
    result = await session.execute(
        select(JobRun).where(JobRun.status == JobStatus.RUNNING, JobRun.started_at.is_not(None))
    )
    timed_out = 0
    for run in result.scalars():
        if run.started_at and now > run.started_at + timedelta(seconds=run.timeout_sec):
            await mark_terminal_failure(session, run, JobStatus.TIMED_OUT, FailureCode.TIMEOUT, "Execution exceeded timeout.", False)
            timed_out += 1
    return timed_out
