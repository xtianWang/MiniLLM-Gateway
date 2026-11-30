import httpx
import pytest

from minillm_gateway.bench import serve
from minillm_gateway.mock_upstream import MockConfig, create_mock_app

pytestmark = pytest.mark.anyio
PATH = "/v1/chat/completions"


async def test_cache_stream_and_observability(gateway, payload):
    async with serve(create_mock_app()) as url:
        async with gateway({"upstreams": [{"base_url": url}]}) as (client, _state):
            first = await client.post(PATH, json=payload)
            assert first.status_code == 200
            assert (
                first.json()["choices"][0]["message"]["content"]
                == "Mock reply: Hello world"
            )
            assert first.headers["x-cache"] == "MISS"
            hit = await client.post(PATH, json=payload | {"temperature": 0})
            assert hit.headers["x-cache"] == "HIT"
            assert hit.content == first.content
            assert hit.headers["x-upstream"] == "mock"
            stream = await client.post(PATH, json=payload | {"stream": True})
            assert stream.headers["content-type"].startswith("text/event-stream")
            assert stream.text.endswith("data: [DONE]\n\n")
            assert (await client.post(PATH, json={})).status_code == 422
            assert (await client.get("/health")).json()["status"] == "ok"
            metrics = (await client.get("/metrics")).json()
            assert metrics["status_codes"] == {"200": 3, "422": 1}
            assert metrics["total_requests"] == 4
            assert metrics["ttft_samples"] == 1
            assert metrics["ttft_ms"]["p50"] > 0
            assert metrics["cache_hits"] == metrics["cache_misses"] == 1
            text = (await client.get("/metrics?format=prometheus")).text
            assert 'minillm_status_codes{code="200"} 3' in text
            assert 'minillm_ttft_ms{quantile="0.95"}' in text


async def test_key_limits(gateway, payload):
    async with serve(create_mock_app()) as url:
        config = {
            "upstreams": [{"base_url": url}],
            "rate_limit": {"capacity": 1, "refill_rate": 0.1},
        }
        async with gateway(config) as (client, _):
            assert (await client.post(PATH, json=payload)).status_code == 200
            rejected = await client.post(PATH, json=payload)
            assert rejected.status_code == 429
            assert int(rejected.headers["retry-after"]) > 0
            assert (
                await client.post(PATH, json=payload, headers={"X-API-Key": "b"})
            ).is_success
            assert (await client.get("/metrics")).json()["rate_limited"] == 1


@pytest.mark.parametrize("timeout", [False, True])
async def test_failover_and_recovery(gateway, payload, timeout):
    fault = MockConfig(
        fail_rate=int(not timeout),
        timeout_rate=int(timeout),
        timeout_delay=0.8,
        base_latency=0,
        jitter=0,
    )
    async with (
        serve(create_mock_app(fault)) as primary,
        serve(create_mock_app()) as secondary,
    ):
        config = {
            "upstreams": [
                {"name": "a", "base_url": primary},
                {"name": "b", "base_url": secondary, "priority": 1},
            ],
            "timeout": 0.3,
            "circuit_breaker": {"failure_threshold": 1, "recovery_timeout": 5},
        }
        async with gateway(config) as (client, state):
            body = payload | {"temperature": 1}
            for _ in range(2):
                answer = await client.post(PATH, json=body)
                assert answer.headers["x-upstream"] == "b"
            metrics = (await client.get("/metrics")).json()
            assert metrics["upstream_failures"] == {"a": 1}
            assert metrics["circuit_breaker_states"]["a"] == "OPEN"
            fault.fail_rate = fault.timeout_rate = 0
            circuit = state.registry.circuits["a"]
            circuit.clock = lambda: circuit.opened + 6
            answer = await client.post(PATH, json=body)
            assert answer.headers["x-upstream"] == "a"
            assert state.registry.states()["a"] == "CLOSED"


async def test_mock_fault_overrides(payload):
    transport = httpx.ASGITransport(app=create_mock_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://mock") as client:
        answer = await client.post(
            PATH + "?fail_rate=1", json=payload, headers={"x-mock-status-code": "418"}
        )
        assert answer.status_code == 418
        assert (
            await client.post(PATH + "?fail_rate=2", json=payload)
        ).status_code == 422


class ScriptedStream(httpx.AsyncByteStream):
    """An upstream body that can time out at a specific chunk boundary."""

    def __init__(self, *events):
        self.events = events
        self.closed = False

    async def __aiter__(self):
        for event in self.events:
            if isinstance(event, Exception):
                raise event
            yield event

    async def aclose(self):
        self.closed = True


async def test_stream_retry_before_headers(gateway, payload):
    failing = ScriptedStream(httpx.ReadTimeout("no first byte"))
    first = b'data: {"choices":[{"delta":{"content":"hello"}}]}\r\n\r\n'
    rest = b"data: [DONE]\r\n\r\n"
    succeeding = ScriptedStream(first[:15], first[15:], rest)
    calls = []

    def handle(request):
        calls.append(request.url.host)
        body = failing if request.url.host == "primary" else succeeding
        return httpx.Response(200, stream=body)

    config = {
        "upstreams": [
            {"name": "a", "base_url": "http://primary"},
            {"name": "b", "base_url": "http://secondary", "priority": 1},
        ]
    }
    async with gateway(config) as (client, state):
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as upstream:
            state.router.client = upstream
            answer = await client.post(PATH, json=payload | {"stream": True})
            assert answer.headers["x-upstream"] == "b"
            assert answer.content == first + rest
            assert calls == ["primary", "secondary"]
            assert failing.closed and succeeding.closed
            assert state.metrics.upstream_failures == {"a": 1}
            assert len(state.metrics.ttft) == 1


async def test_stream_timeout_after_first_chunk(gateway, payload):
    body = ScriptedStream(b": keepalive\n\n", httpx.ReadTimeout("lost stream"))
    calls = []

    def handle(request):
        calls.append(request.url.host)
        return httpx.Response(200, stream=body)

    config = {"circuit_breaker": {"failure_threshold": 1}}
    async with gateway(config) as (client, state):
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as upstream:
            state.router.client = upstream
            with pytest.raises(httpx.ReadTimeout):
                await client.post(PATH, json=payload | {"stream": True})
            assert len(calls) == 1
            assert body.closed
            assert not state.metrics.ttft
            assert state.registry.states() == {"mock": "OPEN"}
            assert state.metrics.upstream_failures == {"mock": 1}


async def test_exhausted_upstreams_and_open_circuit(gateway, payload):
    config = {"circuit_breaker": {"failure_threshold": 1}}
    transport = httpx.MockTransport(lambda _: httpx.Response(503))
    async with gateway(config) as (client, state):
        async with httpx.AsyncClient(transport=transport) as upstream:
            state.router.client = upstream
            exhausted = await client.post(PATH, json=payload)
            unavailable = await client.post(PATH, json=payload)
            assert exhausted.status_code == 502
            assert unavailable.status_code == 503
            assert state.metrics.upstream_failures == {"mock": 1}
            assert state.metrics.cache_hits == 0


async def test_upstream_client_error_preserves_status(gateway, payload):
    def handle(request):
        return httpx.Response(
            429, json={"error": "quota"}, headers={"Retry-After": "4"}
        )

    async with gateway() as (client, state):
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as upstream:
            state.router.client = upstream
            answer = await client.post(PATH, json=payload | {"stream": True})
            assert answer.status_code == 429
            assert answer.json() == {"error": "quota"}
            assert answer.headers["retry-after"] == "4"
            assert state.registry.states() == {"mock": "CLOSED"}
            assert not state.metrics.upstream_failures


async def test_pool_lifetime(gateway):
    async with gateway() as (_, state):
        pool = state.router.client
        assert not pool.is_closed
    assert pool.is_closed


async def test_weighted_order_with_priorities(gateway, monkeypatch):
    config = {
        "upstreams": [
            {"name": "small", "weight": 1},
            {"name": "large", "weight": 4},
            {"name": "backup", "weight": 100, "priority": 1},
        ]
    }
    # Fix the random variate, leaving the weight and priority calculations visible.
    monkeypatch.setattr(
        "minillm_gateway.router.random.expovariate", lambda weight: 1 / weight
    )
    async with gateway(config) as (_, state):
        assert [u.name for u in state.router.candidates()] == [
            "large",
            "small",
            "backup",
        ]


async def test_metric_window_eviction(gateway, payload):
    config = {"metrics_window": 2}
    async with gateway(config) as (client, state):
        for _ in range(3):
            await client.post(PATH, json={"messages": []})
        assert len(state.metrics.latency) == 2
        assert state.metrics.status_codes[422] == 3


async def test_mock_token_limit_matches_stream(payload):
    transport = httpx.ASGITransport(app=create_mock_app())
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as mock:
        request = payload | {"max_tokens": 1}
        answer = await mock.post(PATH, json=request)
        assert answer.json()["choices"][0]["message"]["content"] == "Mock"
        stream = await mock.post(PATH, json=request | {"stream": True})
        assert stream.text.count('"content"') == 1
        assert '"content": "Mock"' in stream.text


async def test_disconnect_releases_half_open_probe(gateway, payload):
    from minillm_gateway.models import ChatCompletionRequest

    body = ScriptedStream(b": ping\n\n", b"data: [DONE]\n\n")
    transport = httpx.MockTransport(lambda _: httpx.Response(200, stream=body))
    config = {"circuit_breaker": {"failure_threshold": 1, "recovery_timeout": 1}}
    async with gateway(config) as (_, state):
        circuit = state.registry.circuits["mock"]
        circuit.finish(circuit.acquire(), False)
        circuit.clock = lambda: circuit.opened + 2
        async with httpx.AsyncClient(transport=transport) as upstream:
            state.router.client = upstream
            req = ChatCompletionRequest(**payload, stream=True)
            response = await state.router.dispatch(req, lambda: None)
            assert circuit.acquire() is None

            async def disconnect(message):
                raise OSError("client disconnected before response headers")

            async def receive():
                return {"type": "http.disconnect"}

            from starlette.requests import ClientDisconnect

            with pytest.raises(ClientDisconnect):
                await response(
                    {"type": "http", "asgi": {"spec_version": "2.4"}},
                    receive,
                    disconnect,
                )
            assert body.closed
            assert circuit.probes == 0
            assert circuit.acquire() is not None
            assert not state.metrics.upstream_failures


async def test_non_stream_body_timeout_retries(gateway, payload):
    body = ScriptedStream(b'{"incomplete":', httpx.ReadTimeout("body timeout"))
    calls = []

    def handle(request):
        calls.append(request.url.host)
        if len(calls) == 1:
            return httpx.Response(200, stream=body)
        return httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}]})

    config = {
        "upstreams": [
            {"name": "one", "base_url": "http://one"},
            {"name": "two", "base_url": "http://two", "priority": 5},
        ]
    }
    async with gateway(config) as (client, state):
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as upstream:
            state.router.client = upstream
            recovered = await client.post(PATH, json=payload)
            cached = await client.post(PATH, json=payload)
            assert calls == ["one", "two"]
            assert (
                recovered.headers["x-upstream"] == cached.headers["x-upstream"] == "two"
            )
            assert cached.headers["x-cache"] == "HIT"
            assert recovered.json() == cached.json()
            assert body.closed


async def test_env_config(monkeypatch, payload):
    from minillm_gateway.config import GatewayConfig
    from minillm_gateway.main import create_app

    monkeypatch.setenv(
        "MINILLM_CONFIG", '{"rate_limit":{"capacity":1,"refill_rate":0.01}}'
    )
    assert GatewayConfig.load().rate_limit.capacity == 1
    assert GatewayConfig.load({}).rate_limit.capacity == 100
    app = create_app()
    async with app.router.lifespan_context(app):
        assert await app.state.limiter.acquire() == (True, 0)
        assert (await app.state.limiter.acquire())[0] is False


@pytest.mark.parametrize(
    "config",
    [
        {"upstreams": []},
        {"upstreams": [{"name": "one"}, {"name": "one"}]},
        {"upstreams": [{"weight": 0}]},
        {"upstreams": [{"base_url": "file:///mock"}]},
        {"max_connections": 0},
        {"rate_limit": {"refill_rate": 0}},
        {"circuit_breaker": {"half_open_max_calls": 0}},
        {"cache": {"ttl": -1}},
    ],
)
async def test_invalid_configuration(config):
    from pydantic import ValidationError

    from minillm_gateway.config import GatewayConfig

    with pytest.raises(ValidationError):
        GatewayConfig.load(config)

async def test_build_error_releases_probe(gateway, payload, monkeypatch):
    from minillm_gateway.circuit_breaker import State
    from minillm_gateway.models import ChatCompletionRequest

    def fail(*args, **kwargs):
        raise ValueError("build failed")

    async with gateway() as (_, state):
        circuit = state.registry.circuits["mock"]
        circuit.transition(State.HALF_OPEN)
        monkeypatch.setattr(state.router.client, "build_request", fail)
        with pytest.raises(ValueError, match="build failed"):
            await state.router.dispatch(ChatCompletionRequest(**payload), lambda: None)
        assert circuit.probes == 0


async def test_stream_cleanup_survives_cancel_scope():
    import anyio
    from minillm_gateway.router import OwnedStream

    closed = []

    async def body():
        yield b"chunk"

    async def cleanup():
        await anyio.sleep(0)
        closed.append(True)

    with anyio.CancelScope() as scope:
        async def send(message):
            scope.cancel()
            await anyio.sleep(0)

        await OwnedStream(body(), cleanup)(
            {"type": "http", "asgi": {"spec_version": "2.4"}}, None, send
        )
    assert closed == [True]
