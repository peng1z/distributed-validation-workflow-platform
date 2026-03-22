# Distributed Validation Workflow Platform

A production-style portfolio project that mirrors internal chip-validation infrastructure: jobs are submitted through a FastAPI control plane, scheduled onto heterogeneous workers using priority and capability matching, executed by distributed worker services, and tracked with durable state transitions, logs, artifacts, retries, and metrics.

## Why This Mirrors Real Validation Infrastructure
- Control-plane and execution-plane responsibilities are separated.
- Scheduling decisions combine priority, age, worker capabilities, and spare capacity.
- The worker lifecycle includes heartbeats, retries, timeouts, and stale-worker reconciliation.
- APIs are explicit enough for both human operators and AI agents.
- Local Docker and Kubernetes deployment assets make the system demoable beyond localhost scripts.

## Repository Layout
```text
workflow-platform/
  services/
    api/
    scheduler/
    worker/
  shared/workflow_platform/
  infra/
    alembic/
    docker/
    k8s/
  tests/
    unit/
    integration/
  scripts/
  docs/
```

## Architecture
See [docs/architecture.md](docs/architecture.md) for the system diagram and design notes.

## Core Features
- `POST /v1/jobs` persists and queues validation runs.
- Priority-aware, capability-aware scheduling across heterogeneous workers.
- Worker heartbeats and stale-worker reconciliation.
- Retries for transient failures and a dead-letter bucket for exhausted runs.
- Persisted logs, artifacts, and state transitions.
- Prometheus metrics plus an operator summary endpoint.
- AI-agent endpoints for plan generation, normalized status, and failure summaries.

## Local Setup
### Prerequisites
- Python 3.9+
- Docker and Docker Compose

### Run With Docker
```bash
docker compose up --build
```

Use bearer tokens from `.env` when calling the API. Operator endpoints require an operator or admin token. Metrics and worker inventory require the admin token. Worker heartbeats require the per-worker token.
The service now fails to start if auth configuration is missing, unless you explicitly set `ALLOW_INSECURE_DEV_AUTH=true` for a throwaway local-only demo.

### Run Services Directly
```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
python scripts/init_db.py
python services/api/main.py
python services/scheduler/main.py
python services/worker/main.py
```

### Test
```bash
pytest
```

## API Examples
### Submit a Job
```bash
curl -X POST http://localhost:8000/v1/jobs \
  -H "Authorization: Bearer $OPERATOR_DEMO_API_KEY" \
  -H "content-type: application/json" \
  -d '{
    "template_name": "pytest-suite",
    "priority": 9,
    "timeout_sec": 5,
    "max_retries": 2,
    "target_capabilities": {"os":"linux","runtime":"python3.11","gpu":false},
    "params": {"steps": 3, "step_delay_ms": 200, "fail_until_attempt": 1}
  }'
```

### Ask the AI-Agent Planner
```bash
curl -X POST http://localhost:8000/v1/agent/plan-run \
  -H "Authorization: Bearer $OPERATOR_DEMO_API_KEY" \
  -H "content-type: application/json" \
  -d '{"objective":"Run the integration validation suite","constraints":{"gpu":false}}'
```

## Scheduling Design
- Runs are ordered by `priority DESC, created_at ASC`.
- Workers must satisfy every requested capability selector.
- Among eligible workers, the scheduler chooses the one with the lowest load ratio and highest spare capacity.
- If no worker matches, the run remains queued with a persisted dispatch reason.

## Reliability and Observability
- State transitions are durable and queryable.
- Heartbeats detect stale workers.
- Transient failures are re-queued until retry budget is exhausted.
- Timeouts are enforced in the worker execution loop and reconciler.
- Metrics expose submissions, retries, completions, queue depth, dispatch latency, and worker utilization.

## Kubernetes Demo
1. Build and tag the three service images expected by [infra/k8s/platform.yaml](infra/k8s/platform.yaml).
2. Apply the manifest with `kubectl apply -f infra/k8s/platform.yaml`.
3. Port-forward the API service with `kubectl port-forward -n workflow-platform svc/workflow-api 8000:8000`.
4. Submit jobs and inspect workers through the same API endpoints used locally.

The Kubernetes manifest intentionally runs a single scheduler deployment. Reconciliation for stale workers and overdue runs is already part of the scheduler loop, so there is no separate CronJob competing with dispatch decisions.

## Security Notes
- Operator endpoints are bearer-token protected.
- Worker heartbeats are bound to pre-registered worker identities and tokens.
- Metrics and worker inventory are admin-only.
- Local secrets are intended to come from an untracked `.env`, not committed files.

## Tradeoffs
- The execution payload is simulated rather than shelling out into arbitrary commands, which keeps the demo safe and deterministic.
- The scheduler uses the database as the source of truth and Redis as the dispatch channel, which is simpler to reason about in a portfolio project than a fully event-sourced design.
- Fine-grained RBAC, external secret managers, autoscaling based on queue metrics, and DAG orchestration are left as follow-on work.

## Resume Bullets
- Built a FastAPI-based distributed validation workflow platform to schedule and execute jobs across heterogeneous worker pools deployed on Kubernetes.
- Designed queue- and worker-based execution pipelines with retries, timeouts, heartbeats, and capability-aware scheduling.
- Exposed structured APIs and machine-readable workflow metadata for both human operators and AI-agent-driven job execution.
- Implemented observability via run-state tracking, logs, metrics, and failure summaries for faster operational debugging.
