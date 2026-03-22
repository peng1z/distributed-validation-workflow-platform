from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from workflow_platform.enums import FailureCode, JobStatus
from workflow_platform.metrics import JOB_COMPLETIONS, JOB_RETRIES
from workflow_platform.models import JobRun
from workflow_platform.services.jobs import append_log, is_terminal, log_transition, mark_terminal_failure, record_artifact
from workflow_platform.services.workers import recalculate_worker_load


class CancelledDuringExecution(Exception):
    """Raised when a run is cancelled while a worker is executing it."""


def classify_failure(params: dict[str, Any], retry_count: int, max_retries: int) -> tuple[bool, FailureCode, str]:
    if params.get("force_timeout"):
        return False, FailureCode.TIMEOUT, "Execution timed out."
    if params.get("fail_until_attempt") is not None:
        threshold = int(params["fail_until_attempt"])
        if retry_count < threshold:
            return True, FailureCode.TRANSIENT_EXECUTION_ERROR, f"Transient failure before attempt {threshold + 1}."
    if params.get("force_fail"):
        return False, FailureCode.TERMINAL_EXECUTION_ERROR, "Forced terminal failure."
    return False, FailureCode.NONE, ""


async def simulate_job_steps(session: AsyncSession, run: JobRun) -> dict[str, Any]:
    steps = int(run.params.get("steps", 3))
    step_delay_ms = int(run.params.get("step_delay_ms", 150))
    for step_index in range(steps):
        await session.refresh(run, attribute_names=["status", "assigned_worker_id"])
        if run.status == JobStatus.CANCELLED:
            raise CancelledDuringExecution()
        await append_log(session, run.id, "INFO", f"Executing validation step {step_index + 1}/{steps}.", "worker")
        await session.flush()
        await asyncio.sleep(step_delay_ms / 1000)
    await session.refresh(run, attribute_names=["status", "assigned_worker_id"])
    if run.status == JobStatus.CANCELLED:
        raise CancelledDuringExecution()
    return {
        "summary": "Validation completed.",
        "steps": steps,
        "worker_id": run.assigned_worker_id,
        "template_name": run.template_name,
        "completed_at": datetime.now(timezone.utc).isoformat(),
    }


async def execute_run(session: AsyncSession, run: JobRun) -> JobRun:
    assigned_worker_id = run.assigned_worker_id
    if run.status == JobStatus.CANCELLED or is_terminal(run.status):
        await append_log(session, run.id, "INFO", "Worker skipped execution because the run is already terminal.", "worker")
        if assigned_worker_id:
            await recalculate_worker_load(session, assigned_worker_id)
        return run

    run.started_at = datetime.now(timezone.utc)
    await log_transition(session, run, JobStatus.RUNNING, "Worker started execution")
    await append_log(session, run.id, "INFO", "Worker started execution.", "worker")
    await session.flush()

    retryable, failure_code, failure_message = classify_failure(run.params, run.retry_count, run.max_retries)
    timeout_budget = run.timeout_sec / 1000 if run.params.get("timeout_unit") == "ms" else run.timeout_sec
    try:
        if failure_code == FailureCode.TIMEOUT:
            await asyncio.wait_for(asyncio.sleep(timeout_budget + 0.05), timeout=timeout_budget)
        result = await asyncio.wait_for(simulate_job_steps(session, run), timeout=timeout_budget)
        if failure_code != FailureCode.NONE:
            raise RuntimeError(failure_message)
    except TimeoutError:
        await mark_terminal_failure(session, run, JobStatus.TIMED_OUT, FailureCode.TIMEOUT, "Execution timed out.", False)
    except CancelledDuringExecution:
        await append_log(session, run.id, "INFO", "Worker observed cancellation during execution.", "worker")
    except RuntimeError as exc:
        if retryable and run.retry_count < run.max_retries:
            run.retry_count += 1
            run.error_code = failure_code
            run.error_message = str(exc)
            run.retryable_failure = True
            run.assigned_worker_id = None
            run.started_at = None
            run.finished_at = None
            await log_transition(session, run, JobStatus.QUEUED, f"Retrying after transient failure: {exc}")
            await append_log(session, run.id, "WARNING", f"Re-queued after transient failure: {exc}", "worker")
            JOB_RETRIES.inc()
        else:
            await mark_terminal_failure(session, run, JobStatus.FAILED, failure_code, str(exc), retryable)
    else:
        await session.refresh(run, attribute_names=["status", "assigned_worker_id"])
        if run.status == JobStatus.CANCELLED:
            await append_log(session, run.id, "INFO", "Worker observed cancellation before completion.", "worker")
            if assigned_worker_id:
                await recalculate_worker_load(session, assigned_worker_id)
            return run
        run.result_payload = result
        run.finished_at = datetime.now(timezone.utc)
        run.error_code = FailureCode.NONE
        run.error_message = None
        run.retryable_failure = False
        await record_artifact(session, run.id, "result.json", str(result))
        await log_transition(session, run, JobStatus.SUCCEEDED, "Execution finished successfully")
        await append_log(session, run.id, "INFO", "Run succeeded.", "worker")
        JOB_COMPLETIONS.labels(status=JobStatus.SUCCEEDED).inc()
    finally:
        if assigned_worker_id:
            await recalculate_worker_load(session, assigned_worker_id)

    return run
