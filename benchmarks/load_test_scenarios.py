from locust import HttpUser, task, between
import random, string, json

def rand_key(n=8):
    return ''.join(random.choice(string.ascii_lowercase) for _ in range(n))

class QueueUser(HttpUser):
    wait_time = between(0.1, 0.5)
    host = "http://localhost:9001"

    @task(3)
    def produce(self):
        self.client.post("/produce", json={"key": rand_key(), "payload": {"x": random.random()}})

    @task(1)
    def consume(self):
        self.client.get("/consume?group=g1&consumer=c1")

class CacheUser(HttpUser):
    wait_time = between(0.2, 0.6)
    host = "http://localhost:9101"

    @task(2)
    def setval(self):
        k = rand_key()
        self.client.post("/cache/set", json={"key": k, "value": random.random()})

    @task(4)
    def getval(self):
        self.client.get(f"/cache/get/{rand_key()}")