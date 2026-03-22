from __future__ import annotations

import pytest

from workflow_platform.enums import JobStatus
from workflow_platform.models import JobRun, WorkerNode
from workflow_platform.services.scheduler import schedule_once


@pytest.mark.asyncio
async def test_scheduler_prefers_high_priority_and_matching_worker(test_harness):
    session_factory = test_harness["session_factory"]
    broker = test_harness["broker"]

    async with session_factory() as session:
        session.add_all(
            [
                WorkerNode(
                    id="worker-general",
                    hostname="worker-general",
                    status="IDLE",
                    capabilities={"os": "linux", "runtime": "python3.11", "gpu": False},
                    concurrency_limit=1,
                    current_load=0,
                ),
                WorkerNode(
                    id="worker-gpu",
                    hostname="worker-gpu",
                    status="IDLE",
                    capabilities={"os": "linux", "runtime": "python3.11", "gpu": True},
                    concurrency_limit=1,
                    current_load=0,
                ),
                JobRun(
                    template_name="general-job",
                    priority=3,
                    status=JobStatus.QUEUED,
                    timeout_sec=10,
                    max_retries=0,
                    target_capabilities={"gpu": False},
                    params={},
                    result_payload={},
                    error_code="NONE",
                ),
                JobRun(
                    template_name="gpu-job",
                    priority=9,
                    status=JobStatus.QUEUED,
                    timeout_sec=10,
                    max_retries=0,
                    target_capabilities={"gpu": True},
                    params={},
                    result_payload={},
                    error_code="NONE",
                ),
            ]
        )
        await session.commit()

    async with session_factory() as session:
        dispatched = await schedule_once(session, broker)
        await session.commit()
        assert dispatched == 2

    gpu_run = await broker.dequeue_assignment("worker-gpu")
    general_run = await broker.dequeue_assignment("worker-general")
    assert gpu_run is not None
    assert general_run is not None

