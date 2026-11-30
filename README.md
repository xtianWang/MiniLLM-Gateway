# MiniLLM-Gateway 1.0

轻量级异步 LLM 网关，提供 OpenAI 风格的聊天接口、SSE 流式转发和离线压测。A Python 3.11+ gateway with per-client rate limits, upstream failover, and a built-in mock that runs on loopback. All runtime state lives in one worker process.

```mermaid
flowchart LR
    Client[Client / bench] --> Bucket[Token bucket]
    Bucket --> Lookup{Cache eligible?}
    Lookup -->|yes| Cache[TTL + LRU]
    Lookup -->|no| Router
    Cache -->|miss| Router[Priority + weight]
    Cache -->|hit| Client
    Router --> Circuit[Per-upstream circuit breaker]
    Circuit --> Pool[Shared HTTPX pool]
    Pool --> Mock[Mock / compatible upstream]
    Mock -->|JSON or SSE| Client
```

## 快速开始 · Quickstart

From the repository root in PowerShell, create an environment and install the package with test dependencies. Installation requires available packages or a local wheelhouse. Both benchmark modes run entirely offline after installation.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[test]"
python -m pytest -v
python -m minillm_gateway.bench --self-contained --requests 50 --concurrency 10
python -m minillm_gateway.bench --self-contained --stream --requests 30 --concurrency 10
```

独立运行时，在两个终端分别执行 `minillm-mock` 和 `minillm-gateway`。The mock listens on port 8001 and the gateway on 8000. To benchmark an existing gateway, pass the full chat endpoint to `minillm-bench --url`.

```powershell
$body = '{"model":"mock","messages":[{"role":"user","content":"Hello"}],"temperature":0}'
Invoke-WebRequest http://127.0.0.1:8000/v1/chat/completions -Method Post -ContentType application/json -Body $body
Invoke-RestMethod http://127.0.0.1:8000/health
Invoke-RestMethod http://127.0.0.1:8000/metrics
```

## 设计与观测 · Engineering notes

| Component | Behavior |
| --- | --- |
| 连接池 / pool | FastAPI lifespan creates one async HTTP client per gateway worker and closes it on shutdown. Pool limits, connect timeout, and I/O timeout are configurable. |
| 限流 / admission | Each API key has a monotonic token bucket. Anonymous requests share one bucket. A rejection returns 429 and an integer Retry-After in seconds. Keys identify buckets only. |
| 路由 / routing | Lower priority numbers run first. Positive weights distribute first choices within a tier. Each eligible upstream is attempted at most once per request. |
| 熔断 / recovery | Consecutive upstream failures open the circuit. After cooldown, bounded half-open probes determine recovery. Generation tickets discard stale outcomes. |
| 缓存 / cache | Successful deterministic JSON replies retain the producing upstream and expire from insertion time. Streaming and positive temperatures bypass lookup. X-Cache reports HIT on reuse and MISS on other successful requests. |
| 流式 / streaming | Forward HTTPX body chunks as they arrive. Failover is possible through the first upstream body read. A later transport failure terminates the stream and counts against its upstream. |
| 指标 / metrics | GET /metrics exposes completed chat attempts by HTTP status, bounded latency and TTFT samples, cache activity, failures and circuit states. Add ?format=prometheus for text exposition. |
| 压测 / benchmark | A bounded worker group shares a client. Self-contained mode starts two Uvicorn servers on OS-assigned loopback ports. Distinct prompts and positive temperature exercise the upstream. |

TTFT measures the first nonempty content delta. The gateway times from request arrival and the benchmark times from client dispatch. Latency covers the full response. RPS includes all completed attempts, including errors. Percentiles use linear interpolation.

## 配置与故障注入 · Configuration

Set JSON environment variables before launching the corresponding process. Times are in seconds. Upstream URLs are base URLs before the chat endpoint path.

```powershell
$env:MINILLM_CONFIG = '{"upstreams":[{"name":"primary","base_url":"http://127.0.0.1:8001","priority":0,"weight":2}],"max_connections":100,"max_keepalive_connections":20,"timeout":5,"connect_timeout":1,"cache":{"capacity":256,"ttl":60},"rate_limit":{"capacity":50,"refill_rate":25},"circuit_breaker":{"failure_threshold":3,"recovery_timeout":5,"half_open_max_calls":1}}'
$env:MINILLM_MOCK_CONFIG = '{"base_latency":0.01,"jitter":0.005,"token_delay":0.005,"fail_rate":0.1,"status_code":503,"timeout_rate":0.02,"timeout_delay":10}'
```

Direct mock calls also accept query parameters `fail_rate`, `status_code`, and `timeout_rate`, or headers such as `X-Mock-Fail-Rate`. For a repeatable failure, use `?fail_rate=1&status_code=503`. For a transport timeout, set the mock delay above the gateway read timeout.


## Benchmark Results / 实测性能与容错数据

Measured on Windows loopback (127.0.0.1) with Python 3.14.6. The client, Uvicorn gateway, and built-in mock upstreams share one event loop. Reproduce from the project environment with `python scripts/run_benchmarks.py`. Each row reports one run.

### 1. Cache hits and misses

Each case sends 100 deterministic requests at concurrency 20 with a 40 ms mock delay. Unique prompts exercise misses. The repeated prompt is warmed once outside the timed batch. Every response is checked for the expected X-Cache header. Speedup is the ratio of hit RPS to miss RPS.

| X-Cache | RPS | Avg ms | P50 ms | P95 ms | P99 ms | RPS speedup |
| --- | --- | --- | --- | --- | --- | --- |
| MISS | 88.53 | 210.04 | 194.75 | 327.78 | 537.21 | 1.00x |
| HIT | 137.36 | 136.48 | 64.42 | 447.38 | 691.91 | 1.55x |

### 2. HTTP 500 failover

The primary returns HTTP 500 on every request. The backup has a 20 ms delay. Every successful response identified the backup in X-Upstream. With concurrency and failure threshold both set to 10, the first batch of ten opened the circuit. The next fifty requests ran during the 300 s cooldown. The two counter readings show how many failures reached the primary in this workload. In other workloads, calls already in flight when the circuit opens can take the total above the threshold.

| Success | Primary state | Threshold | Failures after 10 | Failures after 60 | P95 ms | P99 ms |
| --- | --- | --- | --- | --- | --- | --- |
| 60/60 (100%) | OPEN | 10 | 10 | 10 | 473.04 | 479.23 |

### 3. JSON and SSE concurrency scaling

The mock adds 20 ms per request and 10 ms per streamed token, with zero jitter. Client latency includes the full response. SSE TTFT ends at the first nonempty content delta, and each stream is checked for its closing DONE marker.

| Mode | Concurrency | Requests | RPS | P50 ms | P95 ms | P99 ms | TTFT P50 ms | TTFT P95 ms | TTFT P99 ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| JSON | 10 | 100 | 34.03 | 267.30 | 386.37 | 439.48 | — | — | — |
| JSON | 30 | 100 | 21.71 | 1092.17 | 2635.23 | 3253.60 | — | — | — |
| JSON | 50 | 100 | 22.93 | 1635.18 | 3434.52 | 3725.49 | — | — | — |
| SSE | 10 | 60 | 30.01 | 296.14 | 525.03 | 583.07 | 173.34 | 339.82 | 416.29 |
| SSE | 30 | 60 | 17.84 | 1313.61 | 2799.26 | 3263.16 | 989.18 | 2460.12 | 3142.28 |
