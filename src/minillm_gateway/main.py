import hashlib
import time
from contextlib import asynccontextmanager

import httpx
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, PlainTextResponse, Response

from .cache import AsyncTTLLRUCache, cache_key
from .circuit_breaker import CircuitBreakerRegistry
from .config import GatewayConfig
from .metrics import MetricsCollector
from .models import ChatCompletionRequest
from .rate_limiter import TokenBucketRateLimiter
from .router import UpstreamRouter


class ChatMetricsMiddleware:
    """Measure through final ASGI body delivery, including validation errors."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] != "/v1/chat/completions":
            return await self.app(scope, receive, send)
        start = time.monotonic()
        scope["minillm.start"] = start
        status = 500

        async def observed(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, observed)
        finally:
            scope["app"].state.metrics.complete(
                status, (time.monotonic() - start) * 1000
            )


def create_app(config: GatewayConfig | None = None) -> FastAPI:
    config = config or GatewayConfig.load()

    @asynccontextmanager
    async def lifespan(app):
        state = app.state
        state.metrics = MetricsCollector(config.metrics_window)
        state.cache = AsyncTTLLRUCache(config.cache)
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

    app = FastAPI(title="MiniLLM Gateway", version="1.0.0", lifespan=lifespan)
    app.add_middleware(ChatMetricsMiddleware)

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

    @app.post("/v1/chat/completions")
    async def completions(payload: ChatCompletionRequest, request: Request):
        state = app.state
        key = request.headers.get("x-api-key") or request.headers.get("authorization")
        identity = hashlib.sha256(key.encode()).hexdigest() if key else "anonymous"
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
            state.metrics.cache_misses += 1

        def first_token():
            state.metrics.ttft.append(
                (time.monotonic() - request.scope["minillm.start"]) * 1000
            )

        response = await state.router.dispatch(payload, first_token)
        if key is not None and response.status_code == 200:
            await state.cache.put(key, response.body, response.headers["x-upstream"])
        return response

    return app


def main():
    uvicorn.run(create_app(), host="127.0.0.1", port=8000)


if __name__ == "__main__":
    main()
