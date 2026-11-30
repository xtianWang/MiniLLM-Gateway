import asyncio

import pytest

from minillm_gateway.config import RateLimitConfig
from minillm_gateway.rate_limiter import TokenBucketRateLimiter


@pytest.mark.anyio
async def test_atomic_burst_and_refill():
    now = [0.0]
    limiter = TokenBucketRateLimiter(
        RateLimitConfig(capacity=3, refill_rate=0.5), lambda: now[0]
    )
    results = await asyncio.gather(*(limiter.acquire() for _ in range(20)))
    assert results.count((True, 0)) == 3
    assert results.count((False, 2)) == 17
    assert await limiter.acquire("second") == (True, 0)
    now[0] += 1
    assert await limiter.acquire() == (False, 1)
    now[0] += 1
    assert await limiter.acquire() == (True, 0)
    now[0] += 10
    assert await limiter.acquire("third") == (True, 0)
    assert list(limiter.buckets) == ["third"]
