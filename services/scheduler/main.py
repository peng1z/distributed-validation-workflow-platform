from __future__ import annotations

import asyncio
import logging

from workflow_platform.bootstrap import build_broker, build_engine, build_session_factory
from workflow_platform.config import get_settings
from workflow_platform.db import Base
from workflow_platform.logging import configure_logging
from workflow_platform.services.reconciliation import reconcile_overdue_runs, reconcile_stale_workers_and_runs
from workflow_platform.services.scheduler import schedule_once

logger = logging.getLogger("workflow_platform.scheduler")


async def run_scheduler() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = build_engine(settings)
    session_factory = build_session_factory(engine)
    broker = build_broker(settings)

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    try:
        while True:
            async with session_factory() as session:
                dispatched = await schedule_once(session, broker)
                stale = await reconcile_stale_workers_and_runs(session, settings.stale_worker_after_sec)
                overdue = await reconcile_overdue_runs(session)
                await session.commit()
            logger.info("scheduler_cycle_complete", extra={"dispatched": dispatched, "stale_requeues": stale, "timed_out": overdue})
            await asyncio.sleep(settings.scheduler_interval_sec)
    finally:
        await broker.close()
        await engine.dispose()


def main() -> None:
    asyncio.run(run_scheduler())


if __name__ == "__main__":
    main()

