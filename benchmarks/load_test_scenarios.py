"""
Locust load testing scenarios for the Distributed Sync System.

Usage:
    # Interactive web UI
    locust -f benchmarks/load_test_scenarios.py --host http://localhost:8001

    # Headless
    locust -f benchmarks/load_test_scenarios.py \
        --host http://localhost \
        --users 50 --spawn-rate 5 \
        --run-time 60s --headless \
        --html benchmarks/report.html
"""
import json
import random
import time
import uuid

from locust import HttpUser, TaskSet, between, task, events


class LockManagerTasks(TaskSet):
    def on_start(self):
        self.client_id = str(uuid.uuid4())
        self.active_locks = []

    @task(3)
    def acquire_exclusive_lock(self):
        resource = f"resource-{random.randint(1, 20)}"
        with self.client.post(
            "http://localhost:8001/lock/acquire",
            json={
                "resource": resource,
                "type": "exclusive",
                "client_id": self.client_id,
                "ttl_seconds": 5,
            },
            name="lock/acquire/exclusive",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                data = resp.json()
                if data.get("success"):
                    self.active_locks.append((data["lock_id"], self.client_id))
                    resp.success()
                else:
                    resp.success()  # timeout/denied is expected under load
            else:
                resp.failure(f"HTTP {resp.status_code}")

    @task(3)
    def acquire_shared_lock(self):
        resource = f"read-resource-{random.randint(1, 10)}"
        with self.client.post(
            "http://localhost:8001/lock/acquire",
            json={
                "resource": resource,
                "type": "shared",
                "client_id": self.client_id,
                "ttl_seconds": 5,
            },
            name="lock/acquire/shared",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                data = resp.json()
                if data.get("success"):
                    self.active_locks.append((data["lock_id"], self.client_id))
            resp.success()

    @task(2)
    def release_lock(self):
        if not self.active_locks:
            return
        lock_id, client_id = self.active_locks.pop(0)
        self.client.post(
            "http://localhost:8001/lock/release",
            json={"lock_id": lock_id, "client_id": client_id},
            name="lock/release",
        )

    @task(1)
    def check_lock_status(self):
        resource = f"resource-{random.randint(1, 20)}"
        self.client.get(
            "http://localhost:8001/lock/status",
            params={"resource": resource},
            name="lock/status",
        )


class QueueTasks(TaskSet):
    def on_start(self):
        self.consumer_id = str(uuid.uuid4())
        self.topics = [f"topic-{i}" for i in range(5)]

    @task(4)
    def publish_message(self):
        topic = random.choice(self.topics)
        self.client.post(
            "http://localhost:8011/queue/publish",
            json={
                "message_id": str(uuid.uuid4()),
                "topic": topic,
                "payload": {
                    "data": f"load test message {time.time()}",
                    "priority": random.randint(0, 3),
                },
            },
            name="queue/publish",
        )

    @task(3)
    def consume_message(self):
        topic = random.choice(self.topics)
        with self.client.post(
            "http://localhost:8011/queue/consume",
            json={
                "topic": topic,
                "consumer_group": "load-test-group",
                "consumer_id": self.consumer_id,
            },
            name="queue/consume",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                data = resp.json()
                if data.get("success") and data.get("message"):
                    msg_id = data["message"].get("message_id")
                    if msg_id:
                        self.client.post(
                            "http://localhost:8011/queue/ack",
                            json={"message_id": msg_id, "consumer_id": self.consumer_id},
                            name="queue/ack",
                        )
            resp.success()

    @task(1)
    def check_queue_status(self):
        topic = random.choice(self.topics)
        self.client.get(
            "http://localhost:8011/queue/status",
            params={"topic": topic},
            name="queue/status",
        )


class CacheTasks(TaskSet):
    def on_start(self):
        self.keys = [f"bench-key-{i}" for i in range(50)]
        # Pre-warm some keys
        for key in self.keys[:10]:
            self.client.post(
                "http://localhost:8021/cache/put",
                json={"key": key, "value": {"warmed": True, "ts": time.time()}},
                name="cache/put/warmup",
            )

    @task(5)
    def cache_read(self):
        key = random.choice(self.keys)
        self.client.get(
            "http://localhost:8021/cache/get",
            params={"key": key},
            name="cache/get",
        )

    @task(2)
    def cache_write(self):
        key = random.choice(self.keys)
        self.client.post(
            "http://localhost:8021/cache/put",
            json={"key": key, "value": {"data": str(uuid.uuid4()), "ts": time.time()}},
            name="cache/put",
        )

    @task(1)
    def cache_stats(self):
        self.client.get("http://localhost:8021/cache/stats", name="cache/stats")


class LockUser(HttpUser):
    tasks = [LockManagerTasks]
    wait_time = between(0.1, 0.5)
    host = "http://localhost:8001"


class QueueUser(HttpUser):
    tasks = [QueueTasks]
    wait_time = between(0.1, 0.3)
    host = "http://localhost:8011"


class CacheUser(HttpUser):
    tasks = [CacheTasks]
    wait_time = between(0.05, 0.2)
    host = "http://localhost:8021"


# ─── Quick benchmark without Locust UI ────────────────────────────────────────

if __name__ == "__main__":
    import asyncio
    import aiohttp

    async def quick_bench():
        print("=== Quick Benchmark (no Locust) ===\n")
        results = {}

        async with aiohttp.ClientSession() as session:
            # Cache write benchmark
            start = time.monotonic()
            tasks = []
            for i in range(100):
                tasks.append(session.post(
                    "http://localhost:8021/cache/put",
                    json={"key": f"qbench-{i}", "value": {"i": i}},
                ))
            responses = await asyncio.gather(*tasks, return_exceptions=True)
            elapsed = time.monotonic() - start
            success = sum(1 for r in responses if not isinstance(r, Exception))
            results["cache_write"] = {"count": success, "elapsed": elapsed, "rps": success / elapsed}

            # Cache read benchmark
            start = time.monotonic()
            read_tasks = []
            for i in range(100):
                read_tasks.append(session.get(
                    "http://localhost:8021/cache/get",
                    params={"key": f"qbench-{i % 50}"},
                ))
            responses = await asyncio.gather(*read_tasks, return_exceptions=True)
            elapsed = time.monotonic() - start
            success = sum(1 for r in responses if not isinstance(r, Exception))
            results["cache_read"] = {"count": success, "elapsed": elapsed, "rps": success / elapsed}

            # Queue publish benchmark
            start = time.monotonic()
            pub_tasks = []
            for i in range(50):
                pub_tasks.append(session.post(
                    "http://localhost:8011/queue/publish",
                    json={"message_id": str(uuid.uuid4()), "topic": "bench-topic", "payload": {"i": i}},
                ))
            responses = await asyncio.gather(*pub_tasks, return_exceptions=True)
            elapsed = time.monotonic() - start
            success = sum(1 for r in responses if not isinstance(r, Exception))
            results["queue_publish"] = {"count": success, "elapsed": elapsed, "rps": success / elapsed}

        print(f"{'Operation':<20} {'Requests':>8} {'Elapsed':>8} {'RPS':>8}")
        print("-" * 50)
        for op, r in results.items():
            print(f"{op:<20} {r['count']:>8} {r['elapsed']:>7.2f}s {r['rps']:>7.1f}")

    asyncio.run(quick_bench())
