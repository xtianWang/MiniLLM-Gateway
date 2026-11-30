"""Run the offline experiments and print Markdown tables for the README."""

import asyncio
import os
import re
import subprocess
import sys
import tempfile
from collections import Counter
from contextlib import AsyncExitStack, asynccontextmanager
from statistics import mean
from time import perf_counter

import httpx

from minillm_gateway.bench import benchmark
from minillm_gateway.config import GatewayConfig
from minillm_gateway.metrics import percentile
from minillm_gateway.mock_upstream import MockConfig

CHAT = "/v1/chat/completions"


@asynccontextmanager
async def server(factory, variable, settings):
    # Let Uvicorn bind port zero atomically and announce its assigned address.
    with tempfile.TemporaryFile() as diagnostics:
        process = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "minillm_gateway." + factory,
             "--factory", "--host", "127.0.0.1", "--port", "0", "--no-access-log"],
            env={**os.environ, variable: settings.model_dump_json()}, stderr=diagnostics,
        )
        try:
            async with asyncio.timeout(30):
                while True:
                    diagnostics.seek(0)
                    output = diagnostics.read()
                    if process.poll() is not None:
                        raise RuntimeError(output.decode(errors="replace"))
                    address = re.search(rb"Uvicorn running on (http://127[.]0[.]0[.]1:[0-9]+)", output)
                    if address:
                        break
                    await asyncio.sleep(0.05)
            yield address[1].decode()
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


@asynccontextmanager
async def gateway(*mocks, threshold=3):
    async with AsyncExitStack() as stack:
        upstreams = []
        for priority, (name, config) in enumerate(mocks):
            url = await stack.enter_async_context(server("mock_upstream:create_mock_app", "MINILLM_MOCK_CONFIG", config))
            upstreams.append(dict(name=name, base_url=url, priority=priority))
        config = GatewayConfig.load({
            "upstreams": upstreams,
            "rate_limit": {"capacity": 1000, "refill_rate": 1000},
            "circuit_breaker": {"failure_threshold": threshold, "recovery_timeout": 300},
        })
        url = await stack.enter_async_context(server("main:create_app", "MINILLM_CONFIG", config))
        yield url, upstreams[0]["base_url"]


def table(headers, rows):
    def line(values):
        cells = [f"{v:.2f}" if isinstance(v, float) else str(v) for v in values]
        return "| " + " | ".join(cells) + " |"

    print(line(headers))
    print(line(["---"] * len(headers)))
    for row in rows:
        print(line(row))
    print()


def quantiles(times):
    return [percentile(times, p) for p in (50, 95, 99)]


async def chat(client, prompt, temperature, header, expected):
    payload = {
        "model": "mock",
        "messages": [{"role": "user", "content": prompt}],
        "temperature": temperature,
    }
    start = perf_counter()
    response = await client.post(CHAT, json=payload)
    latency = (perf_counter() - start) * 1000
    response.raise_for_status()
    if response.headers.get(header) != expected:
        raise RuntimeError(f"Expected {header}={expected}, received {response.headers}")
    if not response.json()["choices"][0]["message"]["content"]:
        raise RuntimeError("Empty completion")
    return latency


async def batch(count, concurrency, request):
    indices = iter(range(count))
    times = []

    async def worker():
        for index in indices:
            times.append(await request(index))

    start = perf_counter()
    async with asyncio.TaskGroup() as group:
        for _ in range(concurrency):
            group.create_task(worker())
    return times, count / (perf_counter() - start)


async def cache_experiment():
    rows = []
    mock = MockConfig(base_latency=0.040, jitter=0)
    async with gateway(("mock", mock)) as (url, _), httpx.AsyncClient(
        base_url=url, trust_env=False
    ) as client:
        async def miss(i):
            return await chat(client, f"Unique prompt {i}", 0, "X-Cache", "MISS")

        async def hit(i):
            return await chat(client, "Repeated prompt", 0, "X-Cache", "HIT")

        times, baseline = await batch(100, 20, miss)
        rows.append(["MISS", baseline, mean(times), *quantiles(times), "1.00x"])
        await chat(client, "Repeated prompt", 0, "X-Cache", "MISS")
        times, rps = await batch(100, 20, hit)
        rows.append(["HIT", rps, mean(times), *quantiles(times), f"{rps/baseline:.2f}x"])
    table(["X-Cache", "RPS", "Avg ms", "P50 ms", "P95 ms", "P99 ms", "RPS speedup"], rows)


async def failover_experiment():
    threshold = 10
    primary = MockConfig(base_latency=0.020, jitter=0, fail_rate=1, status_code=500)
    backup = MockConfig(base_latency=0.020, jitter=0)
    async with gateway(("primary", primary), ("backup", backup), threshold=threshold) as (url, _):
        async with httpx.AsyncClient(base_url=url, trust_env=False) as client:
            async def via_backup(i):
                return await chat(client, f"Failover {i}", 1, "X-Upstream", "backup")

            async def primary_metrics():
                response = await client.get("/metrics")
                response.raise_for_status()
                data = response.json()
                return (data["circuit_breaker_states"]["primary"],
                        data["upstream_failures"].get("primary", 0))

            first, _ = await batch(10, 10, via_backup)
            opened = await primary_metrics()
            rest, _ = await batch(50, 10, via_backup)
            state, failures = await primary_metrics()
            if opened != (state, failures) or opened != ("OPEN", threshold):
                raise RuntimeError(f"Unexpected breaker metrics: {opened} -> {(state, failures)}")
    times = first + rest
    table(["Success", "Primary state", "Threshold", "Failures after 10", "Failures after 60",
           "P95 ms", "P99 ms"],
          [[f"{len(times)}/60 ({len(times)/60:.0%})", state, threshold, opened[1], failures,
            *quantiles(times)[1:]]])


async def scaling_experiment():
    rows = []
    mock = MockConfig(base_latency=0.020, jitter=0, token_delay=0.010)
    async with gateway(("mock", mock)) as (url, _):
        for stream, levels, count in [(False, (10, 30, 50), 100), (True, (10, 30), 60)]:
            for concurrency in levels:
                samples, elapsed = await benchmark(url + CHAT, concurrency, count, stream)
                if any(s.status != 200 for s in samples):
                    raise RuntimeError(f"Incomplete responses at concurrency {concurrency}")
                times = [s.elapsed for s in samples]
                ttft = quantiles([s.ttft for s in samples]) if stream else ["—"] * 3
                rows.append(["SSE" if stream else "JSON", concurrency, count, count / elapsed,
                             *quantiles(times), *ttft])
    table(["Mode", "Concurrency", "Requests", "RPS", "P50 ms", "P95 ms", "P99 ms",
           "TTFT P50 ms", "TTFT P95 ms", "TTFT P99 ms"], rows)


async def stampede_experiment():
    mock = MockConfig(base_latency=1, jitter=0)
    async with gateway(("mock", mock)) as (url, upstream), httpx.AsyncClient(
        base_url=url, trust_env=False
    ) as client:
        payload = {"model": "mock", "messages": [{"role": "user", "content": "Stampede"}]}
        replies = await asyncio.gather(*(client.post(CHAT, json=payload) for _ in range(20)))
        counts = Counter(reply.headers["x-cache"] for reply in replies)
        successes = sum(r.status_code == 200 and bool(r.json()["choices"][0]["message"]["content"])
                        for r in replies)
        hits = (await client.get(upstream + "/metrics")).json()["chat_requests"]
        joined = (await client.get("/metrics")).json()["coalesced_requests"]
        if (successes, hits, joined, counts) != (20, 1, 19, {"MISS": 1, "COALESCED": 19}):
            raise RuntimeError(f"Unexpected stampede result: {successes}, {hits}, {joined}, {counts}")
    table(["Client successes", "Upstream hits", "MISS", "COALESCED"],
          [[successes, hits, counts["MISS"], joined]])


async def main():
    await cache_experiment()
    await failover_experiment()
    await scaling_experiment()
    await stampede_experiment()


if __name__ == "__main__":
    asyncio.run(main())
