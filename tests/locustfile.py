from locust import HttpUser, task, between


class DispatchIQUser(HttpUser):
    wait_time = between(1, 3)  # each simulated user waits 1-3s between tasks

    @task(3)
    def submit_job(self):
        self.client.post("/jobs", json={
            "priority": 5,
            "payload": {"task": "load_test_job"}
        })

    @task(1)
    def get_metrics(self):
        self.client.get("/metrics/")
