import random
from collections.abc import AsyncIterator, Callable

import anyio
import httpx
from fastapi import HTTPException
from starlette.responses import Response, StreamingResponse

from .circuit_breaker import CircuitBreakerRegistry
from .config import GatewayConfig
from .metrics import MetricsCollector
from .models import ChatCompletionRequest, TokenDetector


class OwnedStream(StreamingResponse):
    """Release the upstream even if sending downstream headers/body is cancelled."""

    def __init__(self, iterator, cleanup, **kwargs):
        super().__init__(iterator, **kwargs)
        self.cleanup = cleanup

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            with anyio.CancelScope(shield=True):
                try:
                    await self.body_iterator.aclose()
                finally:
                    await self.cleanup()


class UpstreamRouter:
    def __init__(
        self,
        config: GatewayConfig,
        client: httpx.AsyncClient,
        registry: CircuitBreakerRegistry,
        metrics: MetricsCollector,
    ):
        self.upstreams = config.upstreams
        self.client = client
        self.registry = registry
        self.metrics = metrics

    def candidates(self):
        # Exponential race gives weighted sampling without replacement per tier.
        return sorted(
            self.upstreams, key=lambda up: (up.priority, random.expovariate(up.weight))
        )

    async def dispatch(
        self, request: ChatCompletionRequest, first_token: Callable
    ) -> Response:
        attempted = False
        for up in self.candidates():
            circuit = self.registry.circuits[up.name]
            ticket = circuit.acquire()
            if ticket is None:
                continue
            attempted = True
            response = None
            transferred = False
            outcome = None
            try:
                url = str(up.base_url).rstrip("/") + "/v1/chat/completions"
                outbound = self.client.build_request(
                    "POST", url, json=request.model_dump(exclude_none=True)
                )
                response = await self.client.send(outbound, stream=True)
                if response.status_code >= 500:
                    outcome = False
                    continue
                headers = {"X-Upstream": up.name, "X-Cache": "MISS"}
                if request.stream and response.is_success:
                    chunks = response.aiter_bytes()
                    # Delay downstream headers until a body read has succeeded.
                    first = await anext(chunks, None)
                    if first is None:
                        outcome = False
                        continue
                    result = self.streaming(
                        response,
                        chunks,
                        first,
                        circuit,
                        ticket,
                        up.name,
                        first_token,
                        headers,
                    )
                    transferred = True
                    return result
                body = await response.aread()
                outcome = True
                if "retry-after" in response.headers:
                    headers["Retry-After"] = response.headers["retry-after"]
                return Response(
                    body,
                    response.status_code,
                    headers,
                    media_type=response.headers.get("content-type", "application/json"),
                )
            except httpx.RequestError:
                outcome = False
            finally:
                if not transferred:
                    circuit.finish(ticket, outcome)
                    if outcome is False:
                        self.metrics.upstream_failures[up.name] += 1
                    if response is not None:
                        with anyio.CancelScope(shield=True):
                            await response.aclose()
        raise HTTPException(
            502 if attempted else 503,
            "Upstreams failed" if attempted else "No upstream available",
        )

    def streaming(
        self,
        response,
        chunks: AsyncIterator[bytes],
        first: bytes,
        circuit,
        ticket,
        name,
        first_token,
        headers,
    ):
        outcome = None

        async def body():
            nonlocal outcome
            detector = TokenDetector()
            chunk = first
            try:
                while chunk is not None:
                    if detector is not None and detector.feed(chunk):
                        first_token()
                        detector = None
                    yield chunk
                    chunk = await anext(chunks, None)
                outcome = True
            except httpx.RequestError:
                outcome = False
                self.metrics.upstream_failures[name] += 1
                raise

        async def cleanup():
            circuit.finish(ticket, outcome)
            await response.aclose()

        return OwnedStream(
            body(),
            cleanup,
            status_code=response.status_code,
            media_type="text/event-stream",
            headers=headers,
        )
