# API Notes

## Operator Endpoints
- `POST /v1/jobs` submits a run.
- `GET /v1/jobs/{job_id}` returns the latest run state.
- `GET /v1/jobs/{job_id}/logs` returns persisted execution logs.
- `GET /v1/jobs/{job_id}/artifacts` returns artifact references.
- `POST /v1/jobs/{job_id}/cancel` cancels a run idempotently.
- `POST /v1/jobs/{job_id}/retry` re-queues a terminal run idempotently.
- `GET /v1/workers` shows worker capacity and status.
- `POST /v1/workers/heartbeat` registers or refreshes worker status.
- `GET /v1/metrics/summary` returns a compact operational view.

## AI-Agent Endpoints
- `POST /v1/agent/plan-run` converts a high-level objective into a structured execution plan.
- `GET /v1/agent/runs/{job_id}/status` returns a normalized machine-readable lifecycle object.
- `GET /v1/agent/runs/{job_id}/failure-summary` returns retryability and a suggested next action.

## Example Submission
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
  },
  "submitted_by": "engineer@example.com"
}
```

