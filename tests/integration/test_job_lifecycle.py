from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select

from workflow_platform.enums import JobStatus, WorkerStatus
from workflow_platform.models import JobRun, RunStateTransition, WorkerNode
from workflow_platform.schemas import WorkerHeartbeatRequest
from workflow_platform.services.execution import execute_run
from workflow_platform.services.reconciliation import reconcile_stale_workers_and_runs
from workflow_platform.services.scheduler import schedule_once
from workflow_platform.services.jobs import list_run_logs
from workflow_platform.services.workers import upsert_worker


@pytest.mark.asyncio
async def test_job_lifecycle_with_retry_and_logs(test_harness):
    client = test_harness["client"]
    broker = test_harness["broker"]
    session_factory = test_harness["session_factory"]
    operator_headers = test_harness["operator_headers"]
    other_operator_headers = test_harness["other_operator_headers"]

    response = await client.post(
        "/v1/jobs",
        headers=operator_headers,
        json={
            "template_name": "pytest-suite",
            "priority": 8,
            "timeout_sec": 2,
            "max_retries": 2,
            "target_capabilities": {"os": "linux", "runtime": "python3.11", "gpu": False},
            "params": {"steps": 1, "step_delay_ms": 10, "fail_until_attempt": 1},
        },
    )
    assert response.status_code == 201
    job_id = response.json()["id"]
    assert response.json()["submitted_by"] == "operator-demo"

    async with session_factory() as session:
        await upsert_worker(
            session,
            WorkerHeartbeatRequest(
                worker_id="worker-general-1",
                hostname="worker-general-1",
                capabilities={"os": "linux", "runtime": "python3.11", "gpu": False},
                concurrency_limit=1,
            ),
            settings=test_harness["settings"],
        )
        await schedule_once(session, broker)
        await session.commit()

    first_assignment = await broker.dequeue_assignment("worker-general-1")
    assert first_assignment == job_id

    async with session_factory() as session:
        run = (await session.execute(select(JobRun).where(JobRun.id == job_id))).scalar_one()
        await execute_run(session, run)
        await session.commit()

    async with session_factory() as session:
        await schedule_once(session, broker)
        await session.commit()

    second_assignment = await broker.dequeue_assignment("worker-general-1")
    assert second_assignment == job_id

    async with session_factory() as session:
        run = (await session.execute(select(JobRun).where(JobRun.id == job_id))).scalar_one()
        await execute_run(session, run)
        await session.commit()

    job_response = await client.get(f"/v1/jobs/{job_id}", headers=operator_headers)
    assert job_response.status_code == 200
    assert job_response.json()["status"] == "SUCCEEDED"
    assert job_response.json()["retry_count"] == 1

    logs_response = await client.get(f"/v1/jobs/{job_id}/logs", headers=operator_headers)
    assert logs_response.status_code == 200
    assert any("Run succeeded." in entry["message"] for entry in logs_response.json())

    forbidden_response = await client.get(f"/v1/jobs/{job_id}", headers=other_operator_headers)
    assert forbidden_response.status_code == 403


@pytest.mark.asyncio
async def test_worker_heartbeat_requires_matching_token_and_registration(test_harness):
    client = test_harness["client"]

    ok_response = await client.post(
        "/v1/workers/heartbeat",
        headers=test_harness["worker_headers"],
        json={
            "worker_id": "worker-general-1",
            "hostname": "worker-general-1",
            "capabilities": {"os": "linux", "runtime": "python3.11", "gpu": False},
            "concurrency_limit": 1,
        },
    )
    assert ok_response.status_code == 200
    assert ok_response.json()["current_load"] == 0

    spoof_response = await client.post(
        "/v1/workers/heartbeat",
        headers=test_harness["worker_headers"],
        json={
            "worker_id": "worker-general-1",
            "hostname": "worker-general-1",
            "capabilities": {"os": "linux", "runtime": "python3.11", "gpu": True},
            "concurrency_limit": 1,
        },
    )
    assert spoof_response.status_code == 403


@pytest.mark.asyncio
async def test_unregistered_worker_is_rejected_in_domain_layer(test_harness):
    session_factory = test_harness["session_factory"]

    async with session_factory() as session:
        with pytest.raises(ValueError):
            await upsert_worker(
                session,
                WorkerHeartbeatRequest(
                    worker_id="rogue-worker",
                    hostname="rogue-worker",
                    capabilities={"os": "linux"},
                    concurrency_limit=1,
                ),
                settings=test_harness["settings"],
            )


@pytest.mark.asyncio
async def test_cancelled_run_is_not_revived_by_worker_execution(test_harness):
    client = test_harness["client"]
    operator_headers = test_harness["operator_headers"]
    session_factory = test_harness["session_factory"]

    response = await client.post(
        "/v1/jobs",
        headers=operator_headers,
        json={
            "template_name": "pytest-suite",
            "priority": 5,
            "timeout_sec": 5,
            "max_retries": 0,
            "target_capabilities": {"os": "linux", "runtime": "python3.11", "gpu": False},
            "params": {"steps": 2, "step_delay_ms": 10},
        },
    )
    job_id = response.json()["id"]

    async with session_factory() as session:
        run = (await session.execute(select(JobRun).where(JobRun.id == job_id))).scalar_one()
        run.assigned_worker_id = "worker-general-1"
        run.status = JobStatus.CANCELLED
        await session.commit()

    async with session_factory() as session:
        run = (await session.execute(select(JobRun).where(JobRun.id == job_id))).scalar_one()
        await execute_run(session, run)
        await session.commit()

    final_response = await client.get(f"/v1/jobs/{job_id}", headers=operator_headers)
    assert final_response.status_code == 200
    assert final_response.json()["status"] == "CANCELLED"


@pytest.mark.asyncio
async def test_worker_observes_midflight_cancellation(test_harness):
    client = test_harness["client"]
    operator_headers = test_harness["operator_headers"]
    session_factory = test_harness["session_factory"]

    response = await client.post(
        "/v1/jobs",
        headers=operator_headers,
        json={
            "template_name": "pytest-suite",
            "priority": 5,
            "timeout_sec": 5,
            "max_retries": 0,
            "target_capabilities": {"os": "linux", "runtime": "python3.11", "gpu": False},
            "params": {"steps": 3, "step_delay_ms": 30},
        },
    )
    job_id = response.json()["id"]

    async with session_factory() as session:
        run = (await session.execute(select(JobRun).where(JobRun.id == job_id))).scalar_one()
        run.assigned_worker_id = "worker-general-1"
        run.status = JobStatus.DISPATCHED
        await session.commit()

    async def worker_task():
        async with session_factory() as worker_session:
            run = (await worker_session.execute(select(JobRun).where(JobRun.id == job_id))).scalar_one()
            await execute_run(worker_session, run)
            await worker_session.commit()

    task = asyncio.create_task(worker_task())
    await asyncio.sleep(0.04)
    cancel_response = await client.post(f"/v1/jobs/{job_id}/cancel", headers=operator_headers)
    assert cancel_response.status_code == 200
    await task

    final_response = await client.get(f"/v1/jobs/{job_id}", headers=operator_headers)
    assert final_response.json()["status"] == "CANCELLED"


@pytest.mark.asyncio
async def test_scheduler_does_not_duplicate_unmatched_worker_logs(test_harness):
    session_factory = test_harness["session_factory"]
    broker = test_harness["broker"]

    async with session_factory() as session:
        run = JobRun(
            template_name="unmatched-job",
            priority=4,
            status=JobStatus.QUEUED,
            timeout_sec=10,
            max_retries=0,
            target_capabilities={"gpu": True},
            params={},
            result_payload={},
            error_code="NONE",
        )
        session.add(run)
        await session.commit()
        run_id = run.id

    async with session_factory() as session:
        await schedule_once(session, broker)
        await schedule_once(session, broker)
        await session.commit()

    async with session_factory() as session:
        logs = await list_run_logs(session, run_id)

    matching_logs = [entry for entry in logs if entry.message == "No worker currently matches the requested capabilities."]
    assert len(matching_logs) == 1


@pytest.mark.asyncio
async def test_dispatch_and_requeue_transitions_are_persisted(test_harness):
    session_factory = test_harness["session_factory"]
    broker = test_harness["broker"]

    async with session_factory() as session:
        worker = WorkerNode(
            id="worker-general-1",
            hostname="worker-general-1",
            status=WorkerStatus.IDLE,
            capabilities={"os": "linux", "runtime": "python3.11", "gpu": False},
            concurrency_limit=1,
            current_load=0,
        )
        run = JobRun(
            template_name="reconcile-job",
            priority=7,
            status=JobStatus.QUEUED,
            timeout_sec=10,
            max_retries=1,
            target_capabilities={"gpu": False},
            params={},
            result_payload={},
            error_code="NONE",
        )
        session.add_all([worker, run])
        await session.commit()
        run_id = run.id

    async with session_factory() as session:
        await schedule_once(session, broker)
        worker = await session.get(WorkerNode, "worker-general-1")
        worker.last_heartbeat_at = datetime.now(timezone.utc) - timedelta(seconds=60)
        await reconcile_stale_workers_and_runs(session, stale_after_sec=0)
        await session.commit()

    async with session_factory() as session:
        transitions = (
            await session.execute(
                select(RunStateTransition.to_status).where(RunStateTransition.run_id == run_id).order_by(RunStateTransition.timestamp.asc())
            )
        ).scalars().all()
        worker = await session.get(WorkerNode, "worker-general-1")

    assert "DISPATCHED" in transitions
    assert transitions.count("QUEUED") >= 1
    assert worker.status == WorkerStatus.OFFLINE
