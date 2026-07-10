import redis
import json
import time


r = redis.Redis(host='localhost', port=6379, decode_responses=True)


def push_job(job, queue_name,):
    job_data = job.model_dump()
    job_string = json.dumps(job_data)
    r.zadd(queue_name, {job_string: -job.priority})


def pop_job(queue_name):
    result = r.zpopmin(queue_name, count=1)
    if not result:
        return None
    job_string, _ = result[0]
    return json.loads(job_string)


def register_worker(worker_id, started_at):
    r.hset(f"workers:{worker_id}", mapping={"status": "idle",
           "current_job": "", 
           "started_at": started_at,
           "last_seen": time.time()})


def update_worker(worker_id, status, job_id=""):
    r.hset(f"workers:{worker_id}", mapping={
           "status": status, 
           "current_job": job_id,
           "last_seen": time.time()})


def get_all_workers():
    keys = r.keys("workers:*")
    workers = []
    for key in keys:
        data = r.hgetall(key)
        data['worker_id'] = key.replace("workers:", "")
        workers.append(data)
    return workers
