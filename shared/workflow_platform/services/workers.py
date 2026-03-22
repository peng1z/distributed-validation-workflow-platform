from __future__ import annotations

from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from workflow_platform.config import Settings
from workflow_platform.enums import WorkerStatus
from workflow_platform.metrics import WORKER_HEARTBEATS
from workflow_platform.models import JobRun, WorkerNode
from workflow_platform.schemas import WorkerHeartbeatRequest


def validate_worker_registration(payload: WorkerHeartbeatRequest, settings: Settings) -> None:
    registration = settings.registered_workers.get(payload.worker_id)
    if registration is None:
        raise ValueError(f"Worker '{payload.worker_id}' is not registered.")
    expected_hostname = registration.get("hostname")
    expected_capabilities = registration.get("capabilities", {})
    expected_concurrency = int(registration.get("concurrency_limit", 1))
    if payload.hostname != expected_hostname:
        raise ValueError("Worker hostname does not match registration.")
    if payload.capabilities != expected_capabilities:
        raise ValueError("Worker capabilities do not match registration.")
    if payload.concurrency_limit != expected_concurrency:
        raise ValueError("Worker concurrency limit does not match registration.")


async def upsert_worker(session: AsyncSession, payload: WorkerHeartbeatRequest, settings: Settings) -> WorkerNode:
    validate_worker_registration(payload, settings)

    worker = await session.get(WorkerNode, payload.worker_id)
    if worker is None:
        worker = WorkerNode(
            id=payload.worker_id,
            hostname=payload.hostname,
            capabilities=payload.capabilities,
            concurrency_limit=payload.concurrency_limit,
        )
        session.add(worker)

    worker.hostname = payload.hostname
    worker.capabilities = payload.capabilities
    worker.concurrency_limit = payload.concurrency_limit
    active_count = await session.scalar(
        select(func.count()).select_from(JobRun).where(
            JobRun.assigned_worker_id == payload.worker_id,
            JobRun.status.in_(["DISPATCHED", "RUNNING"]),
        )
    )
    worker.current_load = int(active_count or 0)
    worker.status = WorkerStatus.BUSY if worker.current_load >= payload.concurrency_limit else WorkerStatus.IDLE
    worker.last_heartbeat_at = datetime.now(timezone.utc)
    WORKER_HEARTBEATS.inc()
    return worker


async def list_workers(session: AsyncSession) -> list[WorkerNode]:
    result = await session.execute(select(WorkerNode).order_by(WorkerNode.id.asc()))
    return list(result.scalars())


async def mark_stale_workers(session: AsyncSession, stale_after_sec: int) -> list[WorkerNode]:
    threshold = datetime.now(timezone.utc) - timedelta(seconds=stale_after_sec)
    result = await session.execute(
        select(WorkerNode).where(WorkerNode.last_heartbeat_at.is_not(None), WorkerNode.last_heartbeat_at < threshold)
    )
    workers = list(result.scalars())
    for worker in workers:
        worker.status = WorkerStatus.OFFLINE
    return workers


async def recalculate_worker_load(session: AsyncSession, worker_id: str, preserve_offline: bool = False) -> None:
    worker = await session.get(WorkerNode, worker_id)
    if worker is None:
        return
    active_count = await session.scalar(
        select(func.count()).select_from(JobRun).where(
            JobRun.assigned_worker_id == worker_id,
            JobRun.status.in_(["DISPATCHED", "RUNNING"]),
        )
    )
    worker.current_load = int(active_count or 0)
    if preserve_offline and worker.status == WorkerStatus.OFFLINE:
        return
    worker.status = WorkerStatus.BUSY if worker.current_load >= worker.concurrency_limit else WorkerStatus.IDLE
