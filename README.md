# DispatchIQ

A distributed, priority-based job dispatch system built with FastAPI, Redis, and PostgreSQL.

## Architecture

- **API server** (`server/main.py`) — FastAPI app for submitting jobs, streaming job status over SSE, and inspecting worker health. Exposes Prometheus metrics at `/metrics`. A background watchdog task detects workers that stop sending heartbeats and requeues their in-flight job.
- **Workers** (`worker/`) — pull jobs off a Redis-backed priority queue (sorted set), execute them, retry on failure up to `max_attempts`, and publish status updates via Redis pub/sub. Each worker sends a heartbeat every 10 seconds.
- **Persistence** (`db/`) — job records (id, priority, payload, status, attempts) are stored in PostgreSQL via SQLModel, with the payload kept as JSONB.
- **Observability** (`utils/`) — structured JSON logging (`structlog`) and Prometheus counters/gauges/histograms for queue depth, active workers, and job throughput.

## Running locally

1. Start Postgres and Redis:
   ```bash
   docker compose up -d
   ```
2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
3. Run the API server:
   ```bash
   uvicorn server.main:app --reload
   ```
4. Run one or more workers:
   ```bash
   python -m worker.worker
   ```

## API

| Endpoint | Method | Description |
|---|---|---|
| `/jobs` | POST | Submit a new job (`priority`, `payload`) |
| `/jobs/{job_id}` | GET | Fetch a job by id |
| `/jobs/stream` | GET | Server-sent events stream of job status updates |
| `/workers` | GET | List active workers and their status |
| `/metrics` | GET | Prometheus metrics |

## Load testing

```bash
locust -f tests/locustfile.py
```
