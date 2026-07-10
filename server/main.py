import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends
from pydantic import BaseModel
from worker.redis_queue import push_job, get_all_workers, r
from sqlmodel import Session, func, select
from db.database import engine, init_db, get_session
from db.models import Job
from fastapi.responses import StreamingResponse
import time
from utils.logger import logger, setup_logging
from prometheus_client import make_asgi_app
from utils.metrics import jobs_completed_total, jobs_failed_total, queue_depth, active_workers, jobs_submitted_total
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded
from slowapi.middleware import SlowAPIMiddleware
from fastapi import Request

DEAD_THRESHOLD = 30

limiter = Limiter(key_func=get_remote_address)


class JobCreate(BaseModel):
    priority: int
    payload: dict


@asynccontextmanager
async def lifespan(app):
    # starts automatically when server boots
    init_db()
    with Session(engine) as session:
        submitted = session.exec(
            select(func.count(Job.id))
        ).one()
        jobs_submitted_total._value.set(submitted)
    setup_logging()
    asyncio.create_task(watchdog())
    yield

app = FastAPI(lifespan=lifespan)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
app.add_middleware(SlowAPIMiddleware)


@app.get("/")
async def root():
    return {"message": "Hello World"}

# watches for dead workers


async def watchdog():

    while True:
        keys = r.keys("workers:*")
        for key in keys:
            data = r.hgetall(key)
            last_seen = float(data.get("last_seen", 0))
            if time.time() - last_seen > DEAD_THRESHOLD:
                current_job_id = data.get("current_job", "")
                if current_job_id:
                    with Session(engine) as session:
                        job = session.get(Job, current_job_id)
                        job.status = "queued"
                        session.add(job)
                        session.commit()
                        push_job(job, "job_queue")
                        logger.info("worker_removed", worker_key=key)

                r.delete(key)

        queue_depth.set(r.llen("job_queue"))
        active_workers.set(len(r.keys("workers:*")))

        # sync counters from Postgres
        with Session(engine) as session:
            completed = session.exec(
                select(func.count(Job.id)).where(Job.status == "completed")
            ).one()
            failed = session.exec(
                select(func.count(Job.id)).where(Job.status == "failed")
            ).one()
            jobs_completed_total._value.set(completed)
            jobs_failed_total._value.set(failed)

        await asyncio.sleep(15)


@app.post("/jobs")
@limiter.limit("1000/minute")
def submit_job(request: Request, job_data: JobCreate, session: Session = Depends(get_session)):
    job = Job(priority=job_data.priority, payload=job_data.payload)
    session.add(job)
    session.commit()
    session.refresh(job)
    push_job(job, "job_queue")
    jobs_submitted_total.inc()
    return {"job_id": job.id, "status": "queued"}


@app.get("/jobs/stream")
@limiter.limit("10/minute")
async def job_stream(request: Request):
    async def event_generator():
        pubsub = r.pubsub()
        pubsub.subscribe("jobs:all")
        try:
            while True:
                message = pubsub.get_message(ignore_subscribe_messages=True)
                if message:
                    yield f"data: {message['data']}\n\n"
                await asyncio.sleep(0.1)

        finally:
            pubsub.unsubscribe()

    return StreamingResponse(event_generator(), media_type="text/event-stream")

# get a job by giving id


@app.get("/jobs/{job_id}")
@limiter.limit("10/minute")
def get_job(request: Request, job_id: str, session: Session = Depends(get_session)):
    job = session.get(Job, job_id)
    if not job:
        return {"error": "Job not found"}
    return job


@app.get("/workers")
@limiter.limit("10/minute")
def get_workers(request: Request):
    return get_all_workers()


metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)
