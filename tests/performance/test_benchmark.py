"""
Performance benchmark tests.
Run after Docker Compose is up:
    pytest tests/performance/ -v -s
"""
import asyncio
import statistics
import time
import uuid

import aiohttp
import pytest

LOCK_NODE = "http://localhost:8001"
QUEUE_NODE = "http://localhost:8011"
CACHE_NODE = "http://localhost:8021"


async def measure_latency(session, url, data):
    start = time.monotonic()
    async with session.post(url, json=data, timeout=aiohttp.ClientTimeout(total=10)) as resp:
        await resp.json()
    return time.monotonic() - start


async def run_concurrent(coro_fn, count: int, concurrency: int):
    semaphore = asyncio.Semaphore(concurrency)
    latencies = []

    async def bounded():
        async with semaphore:
            lat = await coro_fn()
            latencies.append(lat)

    await asyncio.gather(*[bounded() for _ in range(count)])
    return latencies


def print_stats(name, latencies):
    if not latencies:
        print(f"{name}: no data")
        return
    lat_ms = [l * 1000 for l in latencies]
    print(f"\n{'='*50}")
    print(f"Benchmark: {name}")
    print(f"  Requests:  {len(lat_ms)}")
    print(f"  Throughput: {len(lat_ms) / (sum(latencies) or 1):.1f} req/s (estimated)")
    print(f"  Avg:  {statistics.mean(lat_ms):.2f} ms")
    print(f"  Min:  {min(lat_ms):.2f} ms")
    print(f"  Max:  {max(lat_ms):.2f} ms")
    print(f"  P50:  {statistics.median(lat_ms):.2f} ms")
    if len(lat_ms) >= 20:
        sorted_lat = sorted(lat_ms)
        p95_idx = int(len(sorted_lat) * 0.95)
        p99_idx = int(len(sorted_lat) * 0.99)
        print(f"  P95:  {sorted_lat[p95_idx]:.2f} ms")
        print(f"  P99:  {sorted_lat[p99_idx]:.2f} ms")
    return {
        "count": len(lat_ms),
        "avg_ms": round(statistics.mean(lat_ms), 2),
        "p50_ms": round(statistics.median(lat_ms), 2),
        "min_ms": round(min(lat_ms), 2),
        "max_ms": round(max(lat_ms), 2),
    }


@pytest.mark.asyncio
@pytest.mark.performance
async def test_cache_write_throughput():
    """Benchmark cache write performance."""
    count = 100
    concurrency = 10

    async with aiohttp.ClientSession() as session:
        async def write_op():
            key = f"bench-{uuid.uuid4()}"
            return await measure_latency(session, f"{CACHE_NODE}/cache/put", {
                "key": key, "value": {"data": "benchmark payload", "ts": time.time()}
            })

        latencies = await run_concurrent(write_op, count, concurrency)
        stats = print_stats("Cache Write", latencies)
        assert stats["avg_ms"] < 200, f"Cache write too slow: {stats['avg_ms']}ms avg"


@pytest.mark.asyncio
@pytest.mark.performance
async def test_cache_read_throughput():
    """Benchmark cache read performance with warm cache."""
    count = 100
    concurrency = 10
    warm_key = "warm-bench-key"

    async with aiohttp.ClientSession() as session:
        # Warm up
        await session.post(f"{CACHE_NODE}/cache/put", json={
            "key": warm_key, "value": {"data": "warmed"}
        })
        await asyncio.sleep(0.1)

        async def read_op():
            return await measure_latency(session, f"{CACHE_NODE}/cache/get?key={warm_key}", {})

        # GET doesn't take body, so measure differently
        latencies = []
        sem = asyncio.Semaphore(concurrency)

        async def bounded_read():
            async with sem:
                start = time.monotonic()
                async with session.get(
                    f"{CACHE_NODE}/cache/get",
                    params={"key": warm_key},
                    timeout=aiohttp.ClientTimeout(total=5),
                ) as resp:
                    await resp.json()
                latencies.append(time.monotonic() - start)

        await asyncio.gather(*[bounded_read() for _ in range(count)])
        stats = print_stats("Cache Read (warm)", latencies)
        assert stats["avg_ms"] < 100, f"Cache read too slow: {stats['avg_ms']}ms avg"


@pytest.mark.asyncio
@pytest.mark.performance
async def test_queue_publish_throughput():
    """Benchmark queue publish performance."""
    count = 50
    concurrency = 5
    topic = f"bench-topic-{uuid.uuid4()}"

    async with aiohttp.ClientSession() as session:
        async def publish_op():
            return await measure_latency(session, f"{QUEUE_NODE}/queue/publish", {
                "message_id": str(uuid.uuid4()),
                "topic": topic,
                "payload": {"data": "benchmark", "ts": time.time()},
            })

        latencies = await run_concurrent(publish_op, count, concurrency)
        stats = print_stats("Queue Publish", latencies)
        assert stats["avg_ms"] < 300, f"Queue publish too slow: {stats['avg_ms']}ms avg"


@pytest.mark.asyncio
@pytest.mark.performance
async def test_single_node_vs_distributed_comparison():
    """Compare sequential vs concurrent request performance."""
    count = 20
    topic = f"comparison-{uuid.uuid4()}"

    async with aiohttp.ClientSession() as session:
        # Sequential
        seq_latencies = []
        for i in range(count):
            start = time.monotonic()
            async with session.post(f"{QUEUE_NODE}/queue/publish", json={
                "message_id": str(uuid.uuid4()),
                "topic": topic,
                "payload": {"i": i},
            }) as resp:
                await resp.json()
            seq_latencies.append(time.monotonic() - start)

        # Concurrent
        async def pub():
            start = time.monotonic()
            async with session.post(f"{QUEUE_NODE}/queue/publish", json={
                "message_id": str(uuid.uuid4()),
                "topic": topic,
                "payload": {"concurrent": True},
            }) as resp:
                await resp.json()
            return time.monotonic() - start

        conc_tasks = [pub() for _ in range(count)]
        conc_latencies = await asyncio.gather(*conc_tasks)

        seq_stats = print_stats("Sequential Publishing", seq_latencies)
        conc_stats = print_stats("Concurrent Publishing", list(conc_latencies))

        print(f"\nConcurrent avg: {conc_stats['avg_ms']:.2f}ms vs Sequential avg: {seq_stats['avg_ms']:.2f}ms")
