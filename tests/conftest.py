import httpx
import pytest

from minillm_gateway.config import GatewayConfig
from minillm_gateway.main import create_app


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def payload():
    return {"model": "mock", "messages": [{"role": "user", "content": "Hello world"}]}


@pytest.fixture
def gateway():
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def start(config=None):
        app = create_app(GatewayConfig.load(config or {}))
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as client:
                yield client, app.state

    return start
