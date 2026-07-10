from prometheus_client import Counter, Gauge, Histogram

jobs_submitted_total = Counter(
    "jobs_submitted_total",
    "Total number of jobs submitted"
)

jobs_completed_total = Counter(
    "jobs_completed_total",
    "Total number of jobs completed"
)

jobs_failed_total = Counter(
    "jobs_failed_total",
    "Total number of jobs failed"
)

queue_depth = Gauge(
    "queue_depth",
    "Number of jobs currently waiting in Redis queue"
)

active_workers = Gauge(
    "active_workers",
    "Number of currently active workers"
)

job_processing_duration = Histogram(
    "job_processing_duration_seconds",
    "Time taken to process a job",
    buckets=[0.1, 0.5, 1.0, 2.0, 5.0, 10.0]
)
