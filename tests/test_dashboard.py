import json

import pytest


@pytest.mark.anyio
async def test_dashboard(gateway):
    async with gateway() as (client, _):
        response = await client.get("/dashboard")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    for marker in ("Send Test Burst (10x)", "EventSource", "/metrics/stream", "TTFT", "Circuit breakers"):
        assert marker in response.text


@pytest.mark.anyio
async def test_metrics_stream(gateway):
    async with gateway() as (client, _):
        response = await client.get("/metrics/stream?max_events=2&interval_ms=100")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    events = response.text.strip().split("\n\n")
    assert len(events) == 2
    for event in events:
        assert event.startswith("data: ")
        snapshot = json.loads(event[6:])
        assert {"total_requests", "circuit_breakers"} <= snapshot.keys()
