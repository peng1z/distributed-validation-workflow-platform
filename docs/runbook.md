# Runbook

## Local Demo
1. Copy `.env.example` to `.env` if you want to override defaults.
2. Start infrastructure with `docker compose up --build`.
3. Submit sample jobs with `./scripts/demo_submit_jobs.sh`.
4. Inspect jobs in the API docs at `http://localhost:8000/docs`.
5. Check metrics at `http://localhost:8000/metrics` and `http://localhost:8000/v1/metrics/summary`.

## Failure Simulation
- Set `params.fail_until_attempt` to simulate a transient failure that later succeeds.
- Set `params.force_fail` to simulate a terminal failure.
- Set `params.force_timeout` to simulate a timeout.

## Stale Worker Recovery
- Stop a worker container or pod.
- Wait longer than `STALE_WORKER_AFTER_SEC`.
- The scheduler reconciliation loop will re-queue or fail orphaned runs depending on retry budget.

