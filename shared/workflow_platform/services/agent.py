from __future__ import annotations

from workflow_platform.enums import JobStatus
from workflow_platform.models import JobRun
from workflow_platform.schemas import AgentPlanRequest, AgentPlanResponse, AgentRunStatusResponse, FailureSummaryResponse


def build_run_plan(request: AgentPlanRequest) -> AgentPlanResponse:
    capabilities = {"os": "linux", "runtime": "python3.11", "gpu": False}
    rationale = [
        "Defaulted to the general validation worker pool because no GPU-specific requirement was supplied.",
        "Mapped explicit constraints into worker capability selectors so the scheduler can make deterministic placement decisions.",
        "Kept retries and timeout conservative for validation-style jobs.",
    ]
    capabilities.update(request.constraints)
    return AgentPlanResponse(
        suggested_template_name="pytest-suite" if "test" in request.objective.lower() else "validation-generic",
        target_capabilities=capabilities,
        timeout_sec=900,
        max_retries=2,
        rationale=rationale,
    )


def build_agent_status(run: JobRun) -> AgentRunStatusResponse:
    return AgentRunStatusResponse(
        run_id=run.id,
        lifecycle_state=run.status,
        terminal=run.status in {JobStatus.SUCCEEDED, JobStatus.FAILED, JobStatus.TIMED_OUT, JobStatus.CANCELLED},
        retryable=run.retryable_failure,
        assigned_worker_id=run.assigned_worker_id,
        last_error_code=run.error_code,
        last_error_message=run.error_message,
        started_at=run.started_at,
        finished_at=run.finished_at,
    )


def build_failure_summary(run: JobRun) -> FailureSummaryResponse:
    exhausted = run.retry_count >= run.max_retries
    suggested_action = (
        "Retry is available." if run.retryable_failure and not exhausted else "Inspect logs and adjust worker capabilities or payload."
    )
    return FailureSummaryResponse(
        run_id=run.id,
        status=run.status,
        failure_code=run.error_code,
        failure_message=run.error_message,
        retryable=run.retryable_failure,
        exhausted_retries=exhausted,
        suggested_action=suggested_action,
    )
