import asyncio
import hashlib
import json
import logging
import os
import uuid
import time
from contextlib import asynccontextmanager

import httpx
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, StreamingResponse, JSONResponse, PlainTextResponse, Response

from starlette.datastructures import Headers, MutableHeaders

from .cache import AsyncTTLLRUCache, Singleflight, cache_key
from .circuit_breaker import CircuitBreakerRegistry
from .config import GatewayConfig
from .dashboard import DASHBOARD_HTML
from .metrics import MetricsCollector
from .models import ChatCompletionRequest
from .rate_limiter import TokenBucketRateLimiter
from .router import UpstreamRouter


access_log = logging.getLogger("minillm_gateway.access")
if not access_log.handlers:
    access_log.addHandler(logging.StreamHandler())
access_log.setLevel(logging.INFO)
access_log.propagate = False


class AccessMiddleware:
    """Measure through final ASGI body delivery, including validation errors."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        start = time.monotonic()
        scope["minillm.start"] = start
        request_id = Headers(scope=scope).get("x-request-id") or uuid.uuid4().hex
        fields = dict(request_id=request_id, method=scope["method"], path=scope["path"],
                      status=500, upstream=None, cache=None)
        started = False

        async def observed(message):
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
                headers = MutableHeaders(scope=message)
                headers["X-Request-ID"] = request_id
                if "minillm.cache" in scope:
                    headers["X-Cache"] = scope["minillm.cache"]
                fields.update(status=message["status"], upstream=headers.get("x-upstream"),
                              cache=headers.get("x-cache"))
            await send(message)

        try:
            await self.app(scope, receive, observed)
        except Exception:
            if not started:
                await JSONResponse({"detail": "Internal Server Error"}, 500)(scope, receive, observed)
            raise
        finally:
            fields["latency_ms"] = (time.monotonic() - start) * 1000
            if scope.get("minillm.stream"):
                fields["ttft_ms"] = scope.get("minillm.ttft")
            access_log.info(json.dumps(fields))
            if scope["path"] == "/v1/chat/completions":
                scope["app"].state.metrics.complete(fields["status"], fields["latency_ms"])


def create_app(config: GatewayConfig | None = None) -> FastAPI:
    config = config or GatewayConfig.load()

    @asynccontextmanager
    async def lifespan(app):
        state = app.state
        state.metrics = MetricsCollector(config.metrics_window)
        state.cache = AsyncTTLLRUCache(config.cache)
        state.flights = Singleflight()
        state.limiter = TokenBucketRateLimiter(config.rate_limit)
        state.registry = CircuitBreakerRegistry(
            config.upstreams, config.circuit_breaker
        )
        limits = httpx.Limits(
            max_connections=config.max_connections,
            max_keepalive_connections=config.max_keepalive_connections,
        )
        timeout = httpx.Timeout(config.timeout, connect=config.connect_timeout)
        async with httpx.AsyncClient(
            timeout=timeout, limits=limits, trust_env=False
        ) as client:
            state.router = UpstreamRouter(config, client, state.registry, state.metrics)
            yield

    app = FastAPI(title="MiniLLM Gateway", version="1.3.0", lifespan=lifespan)
    app.add_middleware(AccessMiddleware)

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics(format: str = "json"):
        states = app.state.registry.states()
        collector = app.state.metrics
        if format == "prometheus":
            return PlainTextResponse(
                collector.prometheus(states), media_type="text/plain; version=0.0.4"
            )
        return collector.snapshot(states)

    @app.get("/dashboard", response_class=HTMLResponse)
    async def dashboard():
        return DASHBOARD_HTML

    @app.get("/metrics/stream")
    async def metrics_stream(request: Request, interval_ms: int = 500, max_events: int | None = None):
        delay = max(100, min(interval_ms, 5000)) / 1000

        async def events():
            sent = 0
            while max_events is None or sent < max_events:
                if await request.is_disconnected():
                    return
                states = app.state.registry.states()
                snapshot = app.state.metrics.snapshot(states)
                snapshot["circuit_breakers"] = states
                yield f"data: {json.dumps(snapshot)}\n\n"
                sent += 1
                if max_events is None or sent < max_events:
                    await asyncio.sleep(delay)

        return StreamingResponse(events(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    @app.post("/v1/chat/completions")
    async def completions(payload: ChatCompletionRequest, request: Request):
        state = app.state
        key = request.headers.get("x-api-key") or request.headers.get("authorization")
        identity = hashlib.sha256(key.encode()).hexdigest() if key else "anonymous"
        request.scope["minillm.stream"] = payload.stream
        allowed, retry = await state.limiter.acquire(identity)
        if not allowed:
            state.metrics.rate_limited += 1
            return JSONResponse(
                {"detail": "Rate limit exceeded"},
                429,
                {"Retry-After": str(retry), "X-Cache": "MISS"},
            )
        key = cache_key(payload) if payload.cacheable else None
        if key is not None:
            cached = await state.cache.get(key)
            if cached is not None:
                state.metrics.cache_hits += 1
                body, upstream = cached
                return Response(
                    body,
                    media_type="application/json",
                    headers={"X-Cache": "HIT", "X-Upstream": upstream},
                )

        def first_token():
            elapsed = (time.monotonic() - request.scope["minillm.start"]) * 1000
            request.scope["minillm.ttft"] = elapsed
            state.metrics.ttft.append(elapsed)

        if key is None:
            return await state.router.dispatch(payload, first_token)

        async def produce():
            request.scope["minillm.cache"] = "MISS"
            state.metrics.cache_misses += 1
            response = await state.router.dispatch(payload, first_token)
            if response.status_code == 200:
                await state.cache.put(key, response.body, response.headers["x-upstream"])
            return response.body, response.status_code, dict(response.headers)

        def joined():
            request.scope["minillm.cache"] = "COALESCED"
            state.metrics.coalesced_requests += 1

        body, status, headers = await state.flights.run(key, produce, joined)
        return Response(body, status, headers)

    return app


def main():
    uvicorn.run(create_app(), host=os.getenv("MINILLM_HOST", "127.0.0.1"), port=8000, access_log=False)


if __name__ == "__main__":
    main()
