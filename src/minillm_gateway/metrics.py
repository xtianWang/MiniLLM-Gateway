from collections import Counter, deque
from math import ceil, floor


def percentile(samples, percent: float) -> float:
    """Linear interpolation between neighboring ranks (zero for no samples)."""
    if not 0 <= percent <= 100:
        raise ValueError("percent must be in [0, 100]")
    if not samples:
        return 0.0
    ordered = sorted(samples)
    rank = (len(ordered) - 1) * percent / 100
    low, high = floor(rank), ceil(rank)
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def percentiles(samples) -> dict:
    return {f"p{p}": percentile(samples, p) for p in (50, 95, 99)}


class MetricsCollector:
    """Per-process counters updated synchronously on one event loop."""

    def __init__(self, window: int):
        self.status_codes = Counter()
        self.upstream_failures = Counter()
        self.coalesced_requests = 0
        self.cache_hits = 0
        self.cache_misses = 0
        self.rate_limited = 0
        self.latency = deque(maxlen=window)
        self.ttft = deque(maxlen=window)

    def complete(self, status: int, elapsed_ms: float):
        self.status_codes[status] += 1
        self.latency.append(elapsed_ms)

    def snapshot(self, states: dict) -> dict:
        return {
            "total_requests": self.status_codes.total(),
            "status_codes": dict(self.status_codes),
            "coalesced_requests": self.coalesced_requests,
            "cache_hits": self.cache_hits,
            "cache_misses": self.cache_misses,
            "rate_limited": self.rate_limited,
            "upstream_failures": dict(self.upstream_failures),
            "circuit_breaker_states": states,
            "latency_ms": percentiles(self.latency),
            "ttft_ms": percentiles(self.ttft),
            "ttft_samples": len(self.ttft),
        }

    def prometheus(self, states: dict) -> str:
        data = self.snapshot(states)
        lines = []

        def emit(name, kind, samples):
            name = "minillm_" + name
            lines.append(f"# TYPE {name} {kind}")
            for labels, value in samples:
                lines.append(f"{name}{labels} {value}")

        def label(name, value):
            escaped = (
                str(value)
                .replace("\\", "\\\\")
                .replace("\n", "\\n")
                .replace('"', '\\"')
            )
            return f'{name}="{escaped}"'

        for key in ("total_requests", "cache_hits", "cache_misses", "coalesced_requests", "rate_limited"):
            emit(key, "counter", [("", data[key])])
        for key, dimension in (
            ("status_codes", "code"),
            ("upstream_failures", "upstream"),
        ):
            emit(
                key,
                "counter",
                [("{" + label(dimension, k) + "}", v) for k, v in data[key].items()],
            )
        emit(
            "circuit_breaker_state",
            "gauge",
            [
                (
                    "{" + label("upstream", name) + "," + label("state", state) + "}",
                    int(current == state),
                )
                for name, current in states.items()
                for state in ("CLOSED", "OPEN", "HALF_OPEN")
            ],
        )
        for key in ("latency_ms", "ttft_ms"):
            emit(
                key,
                "gauge",
                [
                    ("{" + label("quantile", p / 100) + "}", data[key][f"p{p}"])
                    for p in (50, 95, 99)
                ],
            )
        return "\n".join(lines) + "\n"
