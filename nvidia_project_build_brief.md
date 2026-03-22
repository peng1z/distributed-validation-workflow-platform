# Distributed Validation Workflow Platform — Build Brief for Codex

## Goal
Build a portfolio project that directly mirrors NVIDIA's software engineer role for chip-validation infrastructure: a production-style platform for submitting, scheduling, executing, and monitoring validation jobs across distributed workers.

The project should prove these resume signals:
- Python backend engineering
- FastAPI service design
- microservices
- async / concurrency / workers
- distributed systems / workflow orchestration
- Kubernetes deployment
- reliability / retries / observability
- internal developer tooling
- APIs usable by both humans and AI agents

## Elevator Pitch
A FastAPI-based workflow orchestration platform that lets engineers submit validation jobs, schedules them onto heterogeneous worker nodes, tracks execution state, retries failures, and exposes structured APIs and dashboards for both human users and AI agents.

## Scope
This should look like a credible internal platform, not a toy CRUD app.

Target scope for v1:
- submit jobs via REST API
- support job priority and worker capability matching
- queue jobs for execution
- run jobs on distributed workers
- persist runs, state transitions, logs, and results
- retry transient failures
- expose metrics and health endpoints
- provide a lightweight UI or API docs for human operators
- deploy to Kubernetes with multiple services

Stretch scope:
- AI-agent-oriented endpoints
- run templates
- scheduled jobs
- autoscaling
- workflow DAGs
- auth / RBAC
- failure summarization

## Recommended Stack
Core:
- Python 3.11+
- FastAPI
- Pydantic
- SQLAlchemy
- PostgreSQL
- Redis
- Celery or RQ for worker orchestration
- Docker
- Kubernetes

Optional but valuable:
- Prometheus metrics
- Grafana dashboard
- Alembic migrations
- pytest
- Locust for load testing
- simple React or HTMX UI

## Architecture
Use a control-plane / execution-plane split.

### Services
1. **API Gateway / Control Plane**
   - FastAPI service
   - accepts job submissions
   - exposes job/query/result APIs
   - validates payloads
   - persists metadata
   - enqueues work

2. **Scheduler Service**
   - consumes pending jobs
   - matches jobs to workers based on capabilities and available capacity
   - sets dispatch decisions
   - supports priority-aware scheduling

3. **Worker Service**
   - executes assigned jobs
   - reports state transitions and heartbeats
   - uploads logs/results
   - supports retries for retryable failures

4. **Result / Log Service**
   - stores structured logs and final artifacts
   - supports querying runs, logs, summaries

5. **Metrics / Observability Layer**
   - health endpoints
   - Prometheus metrics
   - queue depth, success rate, retry count, worker utilization, dispatch latency

### Data Flow
1. Client submits job to FastAPI API.
2. API writes job metadata to Postgres.
3. API enqueues job into Redis-backed queue.
4. Scheduler selects eligible worker pool based on labels/capabilities.
5. Worker receives assignment, executes task, updates status.
6. Logs/results are persisted.
7. Metrics and run history are queryable via API/UI.

## Domain Model
### Main entities
- **JobTemplate**
  - id
  - name
  - command
  - default_timeout_sec
  - default_retries
  - required_capabilities
  - created_by

- **JobRun**
  - id
  - template_id
  - priority
  - status
  - submitted_by
  - created_at
  - started_at
  - finished_at
  - timeout_sec
  - retry_count
  - max_retries
  - target_capabilities
  - assigned_worker_id
  - error_code
  - error_message

- **WorkerNode**
  - id
  - hostname
  - status
  - capabilities (jsonb)
  - concurrency_limit
  - current_load
  - last_heartbeat_at

- **RunLog**
  - id
  - run_id
  - timestamp
  - level
  - message
  - source

- **RunArtifact**
  - id
  - run_id
  - artifact_type
  - path_or_blob_ref
  - checksum

### Enumerations
Job status:
- PENDING
- QUEUED
- DISPATCHED
- RUNNING
- SUCCEEDED
- FAILED
- RETRYING
- TIMED_OUT
- CANCELLED

Worker status:
- IDLE
- BUSY
- UNHEALTHY
- OFFLINE

## API Contract
Design the API to be human-friendly and AI-agent-friendly.

### Core endpoints
- `POST /v1/jobs`
  - submit a job
- `GET /v1/jobs/{job_id}`
  - get job metadata and current state
- `GET /v1/jobs/{job_id}/logs`
  - fetch logs
- `GET /v1/jobs/{job_id}/artifacts`
  - fetch result references
- `POST /v1/jobs/{job_id}/cancel`
  - cancel run
- `POST /v1/jobs/{job_id}/retry`
  - retry failed run
- `GET /v1/workers`
  - list workers and capacities
- `POST /v1/workers/heartbeat`
  - report worker heartbeat
- `GET /v1/metrics/summary`
  - aggregate operational metrics
- `GET /healthz`
  - liveness
- `GET /readyz`
  - readiness

### AI-agent-oriented endpoints
- `POST /v1/agent/plan-run`
  - accept high-level request and return machine-readable run plan
- `GET /v1/agent/runs/{job_id}/status`
  - normalized status object
- `GET /v1/agent/runs/{job_id}/failure-summary`
  - structured failure reason + retryability

### API design rules
- use OpenAPI schemas from FastAPI
- use stable status enums
- use machine-readable error codes
- make retry/cancel idempotent
- use request/response models with explicit fields

## Scheduling Model
Implement a simple but credible scheduler.

### Scheduling inputs
- priority
- required capabilities
- worker availability
- concurrency limit
- queue age

### Scheduling algorithm for v1
- sort pending jobs by priority desc, created_at asc
- filter workers by required capability labels
- choose worker with lowest current_load / highest spare capacity
- if no worker matches, keep job queued and expose reason

### Capability examples
- `os=linux`
- `runtime=python3.11`
- `gpu=false`
- `region=us-west`
- `toolchain=v2`

This mirrors Kubernetes labels/selectors and node assignment concepts. Kubernetes labels/selectors are designed exactly for mapping multidimensional operational metadata onto workloads and resources, and node assignment can be constrained via labels/selectors. ([kubernetes.io](https://kubernetes.io/docs/concepts/overview/working-with-objects/labels/?utm_source=chatgpt.com))

## Execution Model
### Job payload example
```json
{
  "template_name": "pytest-suite",
  "priority": 7,
  "timeout_sec": 600,
  "max_retries": 2,
  "target_capabilities": {
    "os": "linux",
    "runtime": "python3.11",
    "gpu": false
  },
  "params": {
    "suite": "integration",
    "commit_sha": "abc123"
  }
}
```

### Worker behavior
- poll for dispatches or consume queue assignment
- write RUNNING state before execution
- stream logs incrementally
- heartbeat every N seconds
- mark SUCCEEDED / FAILED / TIMED_OUT
- upload artifact references
- classify failure as retryable or terminal

## Reliability Requirements
The project should visibly care about reliability.

Must include:
- retries for transient failures
- timeouts
- heartbeats + stale worker detection
- idempotent retry/cancel semantics
- persisted state transitions
- dead-letter or failure bucket for exhausted retries

Kubernetes Jobs and CronJobs are worth studying as references for execution semantics, retries, and scheduled job behavior. Kubernetes Deployments are appropriate for the long-running services in this project. ([kubernetes.io](https://kubernetes.io/docs/concepts/workloads/controllers/job/?utm_source=chatgpt.com))

## Kubernetes Deployment Plan
Deploy the platform as multiple Kubernetes resources.

### Use these resources
- Deployment for API service
- Deployment for scheduler
- Deployment for worker pool
- Deployment or StatefulSet for Redis/Postgres if local demo only
- Service for API
- ConfigMap for non-secret config
- Secret for credentials
- HorizontalPodAutoscaler for worker pool (stretch)
- CronJob for periodic cleanup / stuck-run reconciliation

Kubernetes is the standard orchestration layer for deploying, scaling, and managing containerized applications. Long-running app services typically use Deployments, while one-off or scheduled execution patterns map naturally to Jobs and CronJobs. ([kubernetes.io](https://kubernetes.io/?utm_source=chatgpt.com))

### Worker heterogeneity simulation
Simulate heterogeneous workers by labeling worker deployments differently:
- `capability.os=linux`
- `capability.runtime=py311`
- `capability.gpu=false`
- `capability.queue=general`

Optional: have separate worker pools for CPU vs GPU or standard vs high-memory.

## Repository Structure
```text
workflow-platform/
  services/
    api/
    scheduler/
    worker/
    metrics/
  shared/
    models/
    schemas/
    utils/
  infra/
    docker/
    k8s/
    helm/          # optional
  tests/
    unit/
    integration/
    e2e/
  scripts/
  docs/
    architecture.md
    api.md
    runbook.md
  README.md
```

## Implementation Instructions for Codex
Ask Codex to build in milestones and keep each milestone runnable.

### Milestone 1 — Skeleton
- create monorepo structure
- bootstrap FastAPI service
- add Postgres models
- add Redis connection
- add Dockerfiles and docker-compose for local dev
- implement `/healthz` and `/readyz`
- add README with local run instructions

### Milestone 2 — Job Submission
- implement `POST /v1/jobs`
- persist `JobRun`
- enqueue into Redis
- implement `GET /v1/jobs/{id}`
- add Pydantic request/response models
- add unit tests

### Milestone 3 — Worker Execution
- implement worker process consuming queued jobs
- state transitions: PENDING -> RUNNING -> SUCCEEDED/FAILED
- write logs and results
- add retry logic
- add timeout handling
- add integration tests

### Milestone 4 — Scheduler
- implement capability-aware scheduler
- implement worker registry and heartbeat
- dispatch based on priority + labels + load
- implement `GET /v1/workers`
- add reconciliation for stale workers/jobs

### Milestone 5 — Observability
- add Prometheus metrics
- expose queue depth, dispatch latency, success rate, retry counts
- add metrics summary endpoint
- add structured logging
- optional Grafana dashboard JSON

### Milestone 6 — Kubernetes
- add k8s manifests for all services
- deploy API, scheduler, worker pools
- include ConfigMaps/Secrets
- include example labels/selectors
- optional HPA for workers
- document deployment steps

### Milestone 7 — AI-Agent Interface
- implement `/v1/agent/plan-run`
- add normalized status response
- add failure-summary endpoint
- document how an agent can submit, monitor, and retry runs

## Coding Standards
- use type hints everywhere
- keep request/response schemas explicit
- separate domain logic from FastAPI route handlers
- prefer async I/O where appropriate
- add structured logs with correlation IDs
- write unit tests for scheduler decisions
- write integration tests for full job lifecycle
- add clear docstrings and architecture notes

FastAPI's OpenAPI generation and typed request/response modeling make it a good fit for strongly structured internal APIs, and its deployment model is straightforward for production-style services. ([fastapi.tiangolo.com](https://fastapi.tiangolo.com/?utm_source=chatgpt.com))

## Non-Functional Requirements
Codex should optimize for:
- readability over cleverness
- production-style structure
- easy local demo and easy Kubernetes demo
- realistic state machine behavior
- observability that is visible in screenshots

## Demo Scenario
The final demo should show:
1. start cluster locally (kind or minikube)
2. register workers with different capabilities
3. submit multiple jobs with different priorities/requirements
4. observe scheduler dispatch decisions
5. watch logs and state transitions
6. show a failed job retrying and then succeeding
7. show metrics dashboard / summary endpoint
8. show an AI-agent endpoint returning machine-readable status

## Acceptance Criteria
Project is done when:
- jobs can be submitted and tracked end-to-end
- workers execute jobs and report status/logs
- scheduling uses priority + capability matching
- retries and timeouts work
- metrics are exposed and meaningful
- deployment works on Kubernetes
- README enables another engineer to run the system
- repo contains architecture diagram and screenshots

## Deliverables Codex should produce
- complete source code
- Dockerfiles
- docker-compose for local demo
- Kubernetes manifests
- database migration scripts
- test suite
- architecture diagram (mermaid is fine)
- sample screenshots or generated UI pages
- polished README with design decisions and tradeoffs

## README Outline
1. Problem statement
2. Architecture overview
3. Why this mirrors real validation infrastructure
4. Local setup
5. Kubernetes deployment
6. API examples
7. Scheduling design
8. Reliability features
9. Observability
10. Tradeoffs and future work

## Resume Bullets After Completion
Use bullets like:
- Built a FastAPI-based distributed validation workflow platform to schedule and execute jobs across heterogeneous worker pools deployed on Kubernetes.
- Designed async queue- and worker-based execution pipelines with retries, timeouts, and capability-aware scheduling to improve reliability and throughput.
- Exposed structured APIs and machine-readable workflow metadata for both human operators and AI-agent-driven job execution.
- Implemented observability features including run-state tracking, worker heartbeats, queue metrics, and failure summaries for rapid operational debugging.

## Prompt You Can Hand to Codex
Build a production-style distributed validation workflow platform in Python that mirrors internal engineering infrastructure used to schedule and execute large volumes of validation jobs. Use FastAPI for the control-plane API, PostgreSQL for persistent metadata, Redis for queueing, and worker services for execution. Implement job submission, priority-based and capability-aware scheduling, worker heartbeats, retries, timeouts, structured logs, metrics, and Kubernetes deployment manifests. Structure the repository like a real backend platform project, with tests, clear separation between route handlers and domain logic, and a polished README including architecture diagrams and deployment steps. Include AI-agent-friendly endpoints with machine-readable status and failure summaries. Make every milestone runnable and testable.

