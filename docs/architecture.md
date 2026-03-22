# Architecture Overview

```mermaid
flowchart LR
    Client["Human or AI Client"] --> API["FastAPI Control Plane"]
    API --> Postgres["PostgreSQL Metadata Store"]
    API --> Redis["Redis Dispatch Broker"]
    Scheduler["Scheduler Service"] --> Postgres
    Scheduler --> Redis
    WorkerGeneral["General Worker Pool"] --> Redis
    WorkerGeneral --> Postgres
    WorkerGpu["GPU Worker Pool"] --> Redis
    WorkerGpu --> Postgres
    API --> Metrics["Prometheus Metrics"]
    Scheduler --> Metrics
    WorkerGeneral --> Metrics
    WorkerGpu --> Metrics
```

## Control Plane
The API service accepts submissions, validates payloads, persists the canonical run record, and exposes operator and AI-agent endpoints. All human and machine consumers interact with the same typed contract.

## Execution Plane
The scheduler reads queued runs from the database, applies priority and capability matching, and pushes assignments to Redis-backed per-worker queues. Workers consume those assignments, execute the run, emit logs and artifacts, and write state transitions back into Postgres.

## Reliability Model
- Run status changes are persisted in `run_state_transitions`.
- Workers send heartbeats and can be marked stale by the scheduler.
- Transient failures are re-queued up to `max_retries`.
- Exhausted failures land in `dead_letter_runs`.
- Metrics expose queue depth, dispatch latency, retries, and worker utilization.

