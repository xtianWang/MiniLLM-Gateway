import asyncio
import json
from collections import Counter
from uuid import UUID

import httpx
import pytest

from minillm_gateway.bench import serve
from minillm_gateway.cache import Singleflight
from minillm_gateway.mock_upstream import MockConfig, create_mock_app

CHAT = "/v1/chat/completions"


@pytest.mark.anyio
async def test_singleflight_error_cancellation_and_retry():
    flights = Singleflight()
    release = asyncio.Event()
    joined = asyncio.Event()

    async def fail():
        await release.wait()
        raise ValueError("upstream failed")

    def start():
        return asyncio.create_task(flights.run("key", fail, joined.set))

    leader, cancelled = start(), start()
    await joined.wait()
    cancelled.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled
    joined.clear()
    follower = start()
    await joined.wait()
    release.set()
    errors = await asyncio.gather(leader, follower, return_exceptions=True)
    assert all(isinstance(error, ValueError) for error in errors)
    assert not flights.pending
    assert await flights.run("key", lambda: asyncio.sleep(0, result=42), joined.set) == 42


@pytest.mark.anyio
async def test_twenty_cold_requests(gateway, payload):
    async with serve(create_mock_app(MockConfig(base_latency=0.1))) as url:
        async with gateway({"upstreams": [{"base_url": url}]}) as (client, _):
            replies = await asyncio.gather(*(client.post(CHAT, json=payload) for _ in range(20)))
            assert all(r.status_code == 200 and r.json()["choices"] for r in replies)
            assert len({r.content for r in replies}) == 1
            assert Counter(r.headers["x-cache"] for r in replies) == {"MISS": 1, "COALESCED": 19}
            assert (await client.post(CHAT, json=payload)).headers["x-cache"] == "HIT"
            async with httpx.AsyncClient(trust_env=False) as observer:
                assert (await observer.get(url + "/metrics")).json()["chat_requests"] == 1
            assert (await client.get("/metrics")).json()["coalesced_requests"] == 19
            assert "minillm_coalesced_requests 19\n" in (await client.get("/metrics?format=prometheus")).text


@pytest.mark.anyio
async def test_request_id_and_access_log(gateway, payload, monkeypatch):
    from minillm_gateway.main import access_log
    lines = []
    monkeypatch.setattr(access_log, "info", lines.append)
    async with serve(create_mock_app()) as url:
        async with gateway({"upstreams": [{"base_url": url}]}) as (client, state):
            generated = (await client.get("/health")).headers["x-request-id"]
            assert UUID(generated).version == 4 and len(generated) == 32
            stream = await client.post(CHAT, json=payload | {"stream": True},
                                       headers={"X-Request-ID": "trace-123"})
            assert stream.headers["x-request-id"] == "trace-123"
            health, chat = map(json.loads, lines)
            assert health["request_id"] == generated
            assert chat == dict(request_id="trace-123", path=CHAT, method="POST", status=200,
                                upstream="mock", cache="MISS", latency_ms=chat["latency_ms"],
                                ttft_ms=chat["ttft_ms"])
            assert 0 < chat["ttft_ms"] <= chat["latency_ms"]
