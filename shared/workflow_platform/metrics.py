from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

METRICS_NAMESPACE = "workflow_platform"

JOB_SUBMISSIONS = Counter(
    f"{METRICS_NAMESPACE}_job_submissions_total",
    "Total job submissions accepted by the API.",
)
JOB_RETRIES = Counter(
    f"{METRICS_NAMESPACE}_job_retries_total",
    "Total job retry attempts.",
)
JOB_COMPLETIONS = Counter(
    f"{METRICS_NAMESPACE}_job_completions_total",
    "Job completions by terminal status.",
    labelnames=("status",),
)
WORKER_HEARTBEATS = Counter(
    f"{METRICS_NAMESPACE}_worker_heartbeats_total",
    "Worker heartbeats received.",
)
QUEUE_DEPTH = Gauge(
    f"{METRICS_NAMESPACE}_queue_depth",
    "Approximate queue depth of schedulable runs.",
)
WORKER_UTILIZATION = Gauge(
    f"{METRICS_NAMESPACE}_worker_utilization_ratio",
    "Average worker utilization ratio.",
)
DISPATCH_LATENCY = Histogram(
    f"{METRICS_NAMESPACE}_dispatch_latency_seconds",
    "Latency between job creation and dispatch.",
)
