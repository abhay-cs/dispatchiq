
import json
import uuid
from worker.redis_queue import push_job, pop_job, register_worker, update_worker, r
from db.models import Job
from db.database import engine
from sqlmodel import Session
import time
import asyncio
import signal
import sys
import logging
from utils.logger import logger, setup_logging
from utils.metrics import jobs_completed_total, jobs_failed_total, job_processing_duration

logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)


HEART_BEAT = 10

worker_id = str(uuid.uuid4())


def publish_job_event(job_id: str, status: str, extra: dict = {}):

    # extra can be used for other info
    payload = {"status": status, "job_id": job_id, **extra}
    r.publish(f"job:{job_id}", json.dumps(payload))
    r.publish(f"jobs:all", json.dumps(payload))


async def worker_loop():

    while True:
        job_data = pop_job("job_queue")
        if job_data:

            job = Job(**job_data)
            # print(
            #     f"[worker] picked up job {job.id} : {job.payload.get('task')} ")
            logger.info("job_picked_up", job_id=job.id,
                        worker_id=worker_id, priority=job.priority)
            start_time = time.time()
            update_worker(worker_id=worker_id, status="working", job_id=job.id)
            job.status = 'running'
            publish_job_event(job.id, "working")
            job.processed_at = time.time()
            try:
                task = job.payload.get("task")
                if task == "send_email":
                    await asyncio.sleep(1)   # simulate network call
                elif task == "process_payment":
                    await asyncio.sleep(2)   # simulate slower API
                elif task == "sync_data":
                    await asyncio.sleep(0.5)
                elif task == "crash_test":
                    raise Exception("Simulated failure!")
                else:
                    await asyncio.sleep(0.1)  # default

                # print(f"running job: {job.payload}")
                logger.info("job_running", payload=job.payload, job_id=job.id)

                job.status = 'completed'
                jobs_completed_total.inc()
                job_processing_duration.observe(time.time() - start_time)
                job.attempts += 1
                update_worker(worker_id=worker_id, status="idle")
                publish_job_event(job.id, "completed",
                                  {"processed_at": job.processed_at})
                with Session(engine) as session:
                    db_job = session.get(Job, job.id)
                    if db_job is not None:
                        db_job.status = job.status
                        db_job.processed_at = job.processed_at
                        db_job.attempts = job.attempts
                        session.add(db_job)
                        session.commit()
                    else:
                        print(
                            f"Warning: job with id {job.id} not found in database")
            except Exception as e:
                logger.error("job_failed", job_id=job.id,
                             attempts=job.attempts)
                job.attempts += 1
                if job.attempts < job.max_attempts:
                    job.status = "pending"
                    with Session(engine) as session:
                        session.add(job)
                        session.commit()
                        push_job(job, "job_queue")
                else:
                    job.status = "failed"
                    jobs_failed_total.inc()
                    publish_job_event(job.id, "failed", {
                                      "attempts": job.attempts})  # 👈

                update_worker(worker_id=worker_id, status="idle")

                with Session(engine) as session:
                    db_job = session.get(Job, job.id)
                    if db_job is not None:
                        db_job.status = job.status
                        db_job.processed_at = job.processed_at
                        db_job.attempts = job.attempts
                        session.add(db_job)
                        session.commit()
                    else:
                        logger.warning("job_not_found_in_db", job_id=job.id)

        else:
            update_worker(worker_id=worker_id, status="idle")
            await asyncio.sleep(1)   # nothing to do, check again in 1 second


def shutdown(sig, frame):
    print(f"[worker] shutting down {worker_id}")
    r.delete(f"workers:{worker_id}")
    sys.exit(0)


async def heartbeat_loop(worker_id):
    while True:
        r.hset(f"workers:{worker_id}", "last_seen", time.time())
        await asyncio.sleep(10)


async def main():
    signal.signal(signal.SIGINT, shutdown)   # triggered on Ctrl+C
    signal.signal(signal.SIGTERM, shutdown)  # triggered on kill
    register_worker(worker_id=worker_id, started_at=time.time())
    setup_logging()
    await asyncio.gather(
        worker_loop(),
        heartbeat_loop(worker_id=worker_id)
    )


if __name__ == "__main__":

    asyncio.run(main())
