from __future__ import annotations

import asyncio
import logging

from sqlalchemy import select

from workflow_platform.bootstrap import build_broker, build_engine, build_session_factory
from workflow_platform.config import get_settings
from workflow_platform.db import Base
from workflow_platform.models import JobRun
from workflow_platform.logging import configure_logging
from workflow_platform.schemas import WorkerHeartbeatRequest
from workflow_platform.services.execution import execute_run
from workflow_platform.services.workers import recalculate_worker_load, upsert_worker

logger = logging.getLogger("workflow_platform.worker")


async def heartbeat_loop(session_factory, worker_payload: WorkerHeartbeatRequest, interval_sec: int) -> None:
    settings = get_settings()
    while True:
        async with session_factory() as session:
            result = await session.execute(select(JobRun).where(JobRun.assigned_worker_id == worker_payload.worker_id))
            active_runs = [run for run in result.scalars() if run.status in {"DISPATCHED", "RUNNING"}]
            await upsert_worker(
                session,
                WorkerHeartbeatRequest(
                    worker_id=worker_payload.worker_id,
                    hostname=worker_payload.hostname,
                    capabilities=worker_payload.capabilities,
                    concurrency_limit=worker_payload.concurrency_limit,
                ),
                settings=settings,
            )
            await session.commit()
        await asyncio.sleep(interval_sec)


async def execution_loop(session_factory, broker, worker_payload: WorkerHeartbeatRequest, poll_interval_sec: int) -> None:
    settings = get_settings()
    while True:
        run_id = await broker.dequeue_assignment(worker_payload.worker_id, timeout_sec=poll_interval_sec)
        if run_id is None:
            continue
        async with session_factory() as session:
            result = await session.execute(select(JobRun).where(JobRun.id == run_id))
            run = result.scalar_one_or_none()
            if run is None:
                logger.warning("run_not_found", extra={"run_id": run_id})
                continue
            await execute_run(session, run)
            await recalculate_worker_load(session, worker_payload.worker_id)
            await upsert_worker(
                session,
                WorkerHeartbeatRequest(
                    worker_id=worker_payload.worker_id,
                    hostname=worker_payload.hostname,
                    capabilities=worker_payload.capabilities,
                    concurrency_limit=worker_payload.concurrency_limit,
                ),
                settings=settings,
            )
            await session.commit()


async def run_worker() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = build_engine(settings)
    session_factory = build_session_factory(engine)
    broker = build_broker(settings)

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    worker_payload = WorkerHeartbeatRequest(
        worker_id=settings.default_worker_id,
        hostname=settings.default_worker_hostname,
        capabilities=settings.default_worker_capabilities,
        concurrency_limit=settings.default_worker_concurrency,
    )

    try:
        await asyncio.gather(
            heartbeat_loop(session_factory, worker_payload, settings.heartbeat_interval_sec),
            execution_loop(session_factory, broker, worker_payload, settings.worker_poll_interval_sec),
        )
    finally:
        await broker.close()
        await engine.dispose()


def main() -> None:
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
