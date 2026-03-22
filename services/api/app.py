from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Request, Response, status
from fastapi.responses import HTMLResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from workflow_platform.auth import Principal, ensure_run_access, require_admin, require_operator, require_worker
from workflow_platform.bootstrap import build_broker, build_engine, build_session_factory
from workflow_platform.config import Settings, get_settings
from workflow_platform.db import Base
from workflow_platform.enums import JobStatus, WorkerStatus
from workflow_platform.logging import configure_logging
from workflow_platform.models import JobRun, WorkerNode
from workflow_platform.schemas import (
    AgentPlanRequest,
    AgentRunStatusResponse,
    FailureSummaryResponse,
    JobResponse,
    JobSubmissionRequest,
    MetricsSummaryResponse,
    RunArtifactResponse,
    RunLogResponse,
    WorkerHeartbeatRequest,
    WorkerResponse,
)
from workflow_platform.service_context import AppContext
from workflow_platform.services.agent import build_failure_summary, build_run_plan, build_agent_status
from workflow_platform.services.jobs import cancel_run, create_job_run, get_job_run, list_run_artifacts, list_run_logs, retry_run
from workflow_platform.services.workers import list_workers, upsert_worker


def create_app(
    settings: Settings | None = None,
    engine=None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    broker=None,
) -> FastAPI:
    config = settings or get_settings()
    configure_logging(config.log_level)
    resolved_engine = engine or build_engine(config)
    resolved_session_factory = session_factory or build_session_factory(resolved_engine)
    resolved_broker = broker or build_broker(config)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.context = AppContext(session_factory=resolved_session_factory, broker=resolved_broker, settings=config)
        async with resolved_engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        yield
        await resolved_broker.close()
        await resolved_engine.dispose()

    app = FastAPI(title="Distributed Validation Workflow Platform", version="0.1.0", lifespan=lifespan)

    async def get_session(request: Request):
        context: AppContext = request.app.state.context
        async with context.session_factory() as session:
            yield session

    @app.get("/", response_class=HTMLResponse)
    async def index() -> str:
        return """
        <html>
          <head><title>Workflow Platform</title></head>
          <body>
            <h1>Distributed Validation Workflow Platform</h1>
            <p>Use the OpenAPI docs for operator interactions.</p>
            <ul>
              <li><a href="/docs">Interactive API Docs</a></li>
              <li><a href="/metrics">Prometheus Metrics</a></li>
            </ul>
          </body>
        </html>
        """

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz(session: AsyncSession = Depends(get_session)) -> dict[str, str]:
        await session.execute(select(1))
        return {"status": "ready"}

    @app.get("/metrics")
    async def metrics(_: Principal = Depends(require_admin)) -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.post("/v1/jobs", response_model=JobResponse, status_code=status.HTTP_201_CREATED)
    async def submit_job(
        payload: JobSubmissionRequest,
        request: Request,
        session: AsyncSession = Depends(get_session),
        principal: Principal = Depends(require_operator),
    ) -> JobResponse:
        run = await create_job_run(session, payload, submitted_by=principal.subject)
        await session.commit()
        await request.app.state.context.broker.notify_submission(run.id)
        await session.refresh(run)
        return JobResponse.model_validate(run)

    @app.get("/v1/jobs/{job_id}", response_model=JobResponse)
    async def get_job(
        job_id: str,
        session: AsyncSession = Depends(get_session),
        principal: Principal = Depends(require_operator),
    ) -> JobResponse:
        run = await get_job_run(session, job_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Job run not found.")
        ensure_run_access(run, principal)
        return JobResponse.model_validate(run)

    @app.get("/v1/jobs/{job_id}/logs", response_model=list[RunLogResponse])
    async def get_job_logs(
        job_id: str,
        session: AsyncSession = Depends(get_session),
        principal: Principal = Depends(require_operator),
    ) -> list[RunLogResponse]:
        run = await get_job_run(session, job_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Job run not found.")
        ensure_run_access(run, principal)
        return [RunLogResponse.model_validate(item) for item in await list_run_logs(session, job_id)]

    @app.get("/v1/jobs/{job_id}/artifacts", response_model=list[RunArtifactResponse])
    async def get_job_artifacts(
        job_id: str,
        session: AsyncSession = Depends(get_session),
        principal: Principal = Depends(require_operator),
    ) -> list[RunArtifactResponse]:
        run = await get_job_run(session, job_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Job run not found.")
        ensure_run_access(run, principal)
        return [RunArtifactResponse.model_validate(item) for item in await list_run_artifacts(session, job_id)]

    @app.post("/v1/jobs/{job_id}/cancel", response_model=JobResponse)
    async def cancel_job(
        job_id: str,
        session: AsyncSession = Depends(get_session),
        principal: Principal = Depends(require_operator),
    ) -> JobResponse:
        run = await get_job_run(session, job_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Job run not found.")
        ensure_run_access(run, principal)
        await cancel_run(session, run)
        await session.commit()
        await session.refresh(run)
        return JobResponse.model_validate(run)

    @app.post("/v1/jobs/{job_id}/retry", response_model=JobResponse)
    async def retry_job(
        job_id: str,
        request: Request,
        session: AsyncSession = Depends(get_session),
        principal: Principal = Depends(require_operator),
    ) -> JobResponse:
        run = await get_job_run(session, job_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Job run not found.")
        ensure_run_access(run, principal)
        previous_status = run.status
        await retry_run(session, run)
        await session.commit()
        if previous_status != run.status:
            await request.app.state.context.broker.notify_submission(run.id)
        await session.refresh(run)
        return JobResponse.model_validate(run)

    @app.get("/v1/workers", response_model=list[WorkerResponse])
    async def get_workers(
        session: AsyncSession = Depends(get_session),
        _: Principal = Depends(require_admin),
    ) -> list[WorkerResponse]:
        return [WorkerResponse.model_validate(worker) for worker in await list_workers(session)]

    @app.post("/v1/workers/heartbeat", response_model=WorkerResponse)
    async def worker_heartbeat(
        payload: WorkerHeartbeatRequest,
        request: Request,
        session: AsyncSession = Depends(get_session),
        principal: Principal = Depends(require_worker),
    ) -> WorkerResponse:
        if payload.worker_id != principal.subject:
            raise HTTPException(status_code=403, detail="Worker token does not match worker_id.")

        try:
            worker = await upsert_worker(session, payload, settings=request.app.state.context.settings)
        except ValueError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        await session.commit()
        await session.refresh(worker)
        return WorkerResponse.model_validate(worker)

    @app.get("/v1/metrics/summary", response_model=MetricsSummaryResponse)
    async def metrics_summary(
        session: AsyncSession = Depends(get_session),
        _: Principal = Depends(require_admin),
    ) -> MetricsSummaryResponse:
        counts = {
            "queued_runs": await session.scalar(select(func.count()).select_from(JobRun).where(JobRun.status == JobStatus.QUEUED)),
            "running_runs": await session.scalar(select(func.count()).select_from(JobRun).where(JobRun.status == JobStatus.RUNNING)),
            "completed_runs": await session.scalar(
                select(func.count()).select_from(JobRun).where(JobRun.status.in_([JobStatus.SUCCEEDED, JobStatus.CANCELLED]))
            ),
            "failed_runs": await session.scalar(
                select(func.count()).select_from(JobRun).where(JobRun.status.in_([JobStatus.FAILED, JobStatus.TIMED_OUT]))
            ),
            "retrying_runs": await session.scalar(select(func.count()).select_from(JobRun).where(JobRun.retry_count > 0)),
            "worker_count": await session.scalar(select(func.count()).select_from(WorkerNode)),
            "idle_workers": await session.scalar(select(func.count()).select_from(WorkerNode).where(WorkerNode.status == WorkerStatus.IDLE)),
            "busy_workers": await session.scalar(select(func.count()).select_from(WorkerNode).where(WorkerNode.status == WorkerStatus.BUSY)),
            "dispatchable_workers": await session.scalar(
                select(func.count()).select_from(WorkerNode).where(WorkerNode.status.in_([WorkerStatus.IDLE, WorkerStatus.BUSY]))
            ),
        }
        workers = (await session.execute(select(WorkerNode))).scalars().all()
        utilization = 0.0
        if workers:
            utilization = sum(worker.current_load / max(worker.concurrency_limit, 1) for worker in workers) / len(workers)
        return MetricsSummaryResponse(
            queued_runs=int(counts["queued_runs"] or 0),
            running_runs=int(counts["running_runs"] or 0),
            completed_runs=int(counts["completed_runs"] or 0),
            failed_runs=int(counts["failed_runs"] or 0),
            retrying_runs=int(counts["retrying_runs"] or 0),
            worker_count=int(counts["worker_count"] or 0),
            idle_workers=int(counts["idle_workers"] or 0),
            busy_workers=int(counts["busy_workers"] or 0),
            dispatchable_workers=int(counts["dispatchable_workers"] or 0),
            avg_worker_utilization=round(utilization, 3),
        )

    @app.post("/v1/agent/plan-run")
    async def plan_run(payload: AgentPlanRequest, _: Principal = Depends(require_operator)) -> dict:
        return build_run_plan(payload).model_dump()

    @app.get("/v1/agent/runs/{job_id}/status", response_model=AgentRunStatusResponse)
    async def agent_status(
        job_id: str,
        session: AsyncSession = Depends(get_session),
        principal: Principal = Depends(require_operator),
    ) -> AgentRunStatusResponse:
        run = await get_job_run(session, job_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Job run not found.")
        ensure_run_access(run, principal)
        return build_agent_status(run)

    @app.get("/v1/agent/runs/{job_id}/failure-summary", response_model=FailureSummaryResponse)
    async def agent_failure_summary(
        job_id: str,
        session: AsyncSession = Depends(get_session),
        principal: Principal = Depends(require_operator),
    ) -> FailureSummaryResponse:
        run = await get_job_run(session, job_id)
        if run is None:
            raise HTTPException(status_code=404, detail="Job run not found.")
        ensure_run_access(run, principal)
        return build_failure_summary(run)

    return app
