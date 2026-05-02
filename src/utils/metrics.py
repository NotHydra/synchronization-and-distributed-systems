import time
import threading
from collections import defaultdict
from typing import Dict, List


class Counter:
    def __init__(self, name: str, description: str = ""):
        self.name = name
        self.description = description
        self._value = 0.0
        self._lock = threading.Lock()

    def inc(self, amount: float = 1.0):
        with self._lock:
            self._value += amount

    def get(self) -> float:
        return self._value

    def prometheus(self) -> str:
        return f"# HELP {self.name} {self.description}\n# TYPE {self.name} counter\n{self.name} {self._value}"


class Gauge:
    def __init__(self, name: str, description: str = ""):
        self.name = name
        self.description = description
        self._value = 0.0
        self._lock = threading.Lock()

    def set(self, value: float):
        with self._lock:
            self._value = value

    def inc(self, amount: float = 1.0):
        with self._lock:
            self._value += amount

    def dec(self, amount: float = 1.0):
        with self._lock:
            self._value -= amount

    def get(self) -> float:
        return self._value

    def prometheus(self) -> str:
        return f"# HELP {self.name} {self.description}\n# TYPE {self.name} gauge\n{self.name} {self._value}"


class Histogram:
    def __init__(self, name: str, description: str = "", buckets: List[float] = None):
        self.name = name
        self.description = description
        self.buckets = buckets or [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0]
        self._observations: List[float] = []
        self._lock = threading.Lock()

    def observe(self, value: float):
        with self._lock:
            self._observations.append(value)

    def get_sum(self) -> float:
        return sum(self._observations)

    def get_count(self) -> int:
        return len(self._observations)

    def get_avg(self) -> float:
        if not self._observations:
            return 0.0
        return self.get_sum() / self.get_count()

    def get_percentile(self, p: float) -> float:
        if not self._observations:
            return 0.0
        sorted_obs = sorted(self._observations)
        idx = int(len(sorted_obs) * p / 100)
        return sorted_obs[min(idx, len(sorted_obs) - 1)]

    def prometheus(self) -> str:
        lines = [f"# HELP {self.name} {self.description}", f"# TYPE {self.name} histogram"]
        with self._lock:
            obs = sorted(self._observations)
        for bucket in self.buckets:
            count = sum(1 for v in obs if v <= bucket)
            lines.append(f'{self.name}_bucket{{le="{bucket}"}} {count}')
        lines.append(f'{self.name}_bucket{{le="+Inf"}} {len(obs)}')
        lines.append(f"{self.name}_sum {sum(obs)}")
        lines.append(f"{self.name}_count {len(obs)}")
        return "\n".join(lines)


class MetricsCollector:
    def __init__(self, node_id: str):
        self.node_id = node_id
        self._counters: Dict[str, Counter] = {}
        self._gauges: Dict[str, Gauge] = {}
        self._histograms: Dict[str, Histogram] = {}

    def counter(self, name: str, description: str = "") -> Counter:
        key = f"{name}{{node=\"{self.node_id}\"}}"
        if key not in self._counters:
            self._counters[key] = Counter(key, description)
        return self._counters[key]

    def gauge(self, name: str, description: str = "") -> Gauge:
        key = f"{name}{{node=\"{self.node_id}\"}}"
        if key not in self._gauges:
            self._gauges[key] = Gauge(key, description)
        return self._gauges[key]

    def histogram(self, name: str, description: str = "") -> Histogram:
        key = f"{name}{{node=\"{self.node_id}\"}}"
        if key not in self._histograms:
            self._histograms[key] = Histogram(key, description)
        return self._histograms[key]

    def render(self) -> str:
        parts = []
        for m in self._counters.values():
            parts.append(m.prometheus())
        for m in self._gauges.values():
            parts.append(m.prometheus())
        for m in self._histograms.values():
            parts.append(m.prometheus())
        return "\n\n".join(parts)

    def snapshot(self) -> dict:
        return {
            "node_id": self.node_id,
            "counters": {k: v.get() for k, v in self._counters.items()},
            "gauges": {k: v.get() for k, v in self._gauges.items()},
            "histograms": {
                k: {
                    "count": v.get_count(),
                    "avg": round(v.get_avg(), 6),
                    "p50": round(v.get_percentile(50), 6),
                    "p95": round(v.get_percentile(95), 6),
                    "p99": round(v.get_percentile(99), 6),
                }
                for k, v in self._histograms.items()
            },
        }


class Timer:
    """Context manager for timing code blocks."""

    def __init__(self, histogram: Histogram):
        self._histogram = histogram
        self._start: float = 0.0

    def __enter__(self):
        self._start = time.monotonic()
        return self

    def __exit__(self, *_):
        elapsed = time.monotonic() - self._start
        self._histogram.observe(elapsed)
