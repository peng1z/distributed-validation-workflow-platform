from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from workflow_platform.broker import Broker
from workflow_platform.enums import FailureCode, JobStatus
from workflow_platform.metrics import DISPATCH_LATENCY
from workflow_platform.models import JobRun
from workflow_platform.services.jobs import append_log, dispatchable_workers, log_transition, pending_runs_query, refresh_queue_depth, worker_matches
from workflow_platform.services.workers import recalculate_worker_load


async def schedule_once(session: AsyncSession, broker: Broker) -> int:
    dispatched = 0
    workers = await dispatchable_workers(session)
    workers_by_id = {worker.id: worker for worker in workers if worker.current_load < worker.concurrency_limit}
    result = await session.execute(await pending_runs_query())
    pending_runs = list(result.scalars())

    for run in pending_runs:
        eligible = [worker for worker in workers_by_id.values() if worker_matches(run.target_capabilities, worker.capabilities)]
        if not eligible:
            reason = "No worker currently matches the requested capabilities."
            should_log = run.dispatch_reason != reason or run.error_code != FailureCode.NO_MATCHING_WORKER
            run.dispatch_reason = reason
            run.error_code = FailureCode.NO_MATCHING_WORKER
            if should_log:
                await append_log(session, run.id, "INFO", run.dispatch_reason, "scheduler")
            continue

        worker = sorted(
            eligible,
            key=lambda item: (item.current_load / max(item.concurrency_limit, 1), -item.concurrency_limit, item.id),
        )[0]
        run.assigned_worker_id = worker.id
        run.started_at = None
        run.dispatch_reason = f"Dispatched to {worker.id} based on capability match and spare capacity."
        await log_transition(session, run, JobStatus.DISPATCHED, run.dispatch_reason)
        session.add(run)
        await append_log(session, run.id, "INFO", run.dispatch_reason, "scheduler")
        await broker.enqueue_assignment(worker.id, run.id)
        worker.current_load += 1
        await recalculate_worker_load(session, worker.id)
        created_at = run.created_at
        if created_at and created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=timezone.utc)
        latency = (datetime.now(timezone.utc) - created_at).total_seconds() if created_at else 0
        if latency >= 0:
            DISPATCH_LATENCY.observe(latency)
        dispatched += 1

    await refresh_queue_depth(session)
    return dispatched
