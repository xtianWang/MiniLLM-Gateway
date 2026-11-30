"""Concurrent chat benchmark with optional loopback servers on ephemeral ports."""

import argparse
import asyncio
import socket
import time
from collections import Counter
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass

import httpx
import uvicorn

from .config import GatewayConfig
from .main import create_app
from .metrics import percentile
from .mock_upstream import create_mock_app
from .models import TokenDetector


class BackgroundServer(uvicorn.Server):
    @contextmanager
    def capture_signals(self):
        # The outer CLI owns process signals while both servers share its loop.
        yield


@asynccontextmanager
async def serve(app):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        server = BackgroundServer(
            uvicorn.Config(
                app,
                log_level="error",
                access_log=False,
                ws="none",
                timeout_graceful_shutdown=2,
            )
        )
        task = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(10):
                while not server.started:
                    if task.done():
                        await task
                        raise RuntimeError("server stopped during startup")
                    await asyncio.sleep(0.005)
            yield f"http://127.0.0.1:{port}"
        finally:
            server.should_exit = True
            await task


@asynccontextmanager
async def target(url, self_contained, concurrency):
    if self_contained:
        async with serve(create_mock_app()) as mock:
            config = GatewayConfig.load(
                {
                    "upstreams": [{"name": "mock", "base_url": mock}],
                    "rate_limit": {
                        "capacity": concurrency * 1000,
                        "refill_rate": concurrency * 1000,
                    },
                }
            )
            async with serve(create_app(config)) as gateway:
                yield gateway + "/v1/chat/completions"
    else:
        yield url


@dataclass
class Sample:
    status: int
    elapsed: float
    ttft: float | None


async def measure(client, url, index, stream):
    payload = {
        "model": "mock",
        "messages": [{"role": "user", "content": f"Benchmark request {index}"}],
        "temperature": 1,
        "stream": stream,
    }
    start = time.perf_counter()
    ttft = None
    try:
        async with client.stream("POST", url, json=payload) as response:
            status = response.status_code
            if stream and response.is_success:
                detector = TokenDetector()
                tail = b""
                for_done = b"data: [DONE]"
                async for chunk in response.aiter_bytes():
                    if ttft is None and detector.feed(chunk):
                        ttft = (time.perf_counter() - start) * 1000
                    tail = (tail + chunk)[-64:]
                if ttft is None or not tail.rstrip().endswith(for_done):
                    status = 0
            else:
                await response.aread()
                if response.is_success:
                    response.json()["choices"][0]["message"]["content"]
    except (httpx.RequestError, ValueError, KeyError, TypeError, IndexError):
        status = 0
    return Sample(status, (time.perf_counter() - start) * 1000, ttft)


async def benchmark(url, concurrency, requests, stream=False):
    indices = iter(range(requests))
    samples = []
    limits = httpx.Limits(
        max_connections=concurrency, max_keepalive_connections=concurrency
    )
    async with httpx.AsyncClient(limits=limits, timeout=60, trust_env=False) as client:

        async def worker():
            for index in indices:
                samples.append(await measure(client, url, index, stream))

        start = time.perf_counter()
        async with asyncio.TaskGroup() as group:
            for _ in range(min(requests, concurrency)):
                group.create_task(worker())
        elapsed = time.perf_counter() - start
    return samples, elapsed


def summary(samples, elapsed, stream):
    counts = Counter(s.status for s in samples)
    success = sum(n for code, n in counts.items() if 200 <= code < 300)
    failures = sum(n for code, n in counts.items() if 500 <= code < 600)
    total = len(samples)
    rows = [
        ("Total", total),
        ("Success", success),
        ("429", counts[429]),
        ("5xx", failures),
        ("Other errors", total - success - counts[429] - failures),
        ("RPS", total / elapsed),
    ]
    times = [s.elapsed for s in samples]
    rows.append(("Latency Avg (ms)", sum(times) / total))
    for name, values in [
        ("Latency", times),
        ("TTFT", [s.ttft for s in samples if s.ttft is not None]),
    ]:
        if name == "TTFT" and not stream:
            continue
        for p in (50, 95, 99):
            rows.append(
                (f"{name} P{p} (ms)", percentile(values, p) if values else "n/a")
            )
    return "\n".join(
        f"{key:<20} {value:>10.2f}"
        if isinstance(value, float)
        else f"{key:<20} {value:>10}"
        for key, value in rows
    )


async def run(args):
    async with target(args.url, args.self_contained, args.concurrency) as url:
        samples, elapsed = await benchmark(
            url, args.concurrency, args.requests, args.stream
        )
    print(summary(samples, elapsed, args.stream))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8000/v1/chat/completions")
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--requests", type=int, default=100)
    parser.add_argument("--stream", action="store_true")
    parser.add_argument("--self-contained", action="store_true")
    args = parser.parse_args()
    if min(args.concurrency, args.requests) < 1:
        parser.error("concurrency and requests must be positive")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
