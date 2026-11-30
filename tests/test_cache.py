import pytest

from minillm_gateway.cache import AsyncTTLLRUCache, cache_key
from minillm_gateway.config import CacheConfig
from minillm_gateway.models import ChatCompletionRequest


@pytest.mark.anyio
async def test_recency_and_fixed_expiry():
    now = [0]
    cache = AsyncTTLLRUCache(CacheConfig(capacity=2, ttl=1), lambda: now[0])
    await cache.put("a", b"a", "one")
    await cache.put("b", b"b", "two")
    now[0] = 0.5
    assert await cache.get("a") == (b"a", "one")
    await cache.put("c", b"c", "two")
    assert await cache.get("b") is None
    now[0] = 1
    assert await cache.get("a") is None
    assert await cache.get("c") == (b"c", "two")


def test_cache_identity_and_eligibility(payload):
    request = ChatCompletionRequest(**payload)
    assert request.cacheable
    assert cache_key(request) == cache_key(
        ChatCompletionRequest(**payload, temperature=0)
    )
    assert cache_key(request) != cache_key(
        ChatCompletionRequest(**payload, max_tokens=1)
    )
    assert not ChatCompletionRequest(**payload, temperature=1).cacheable
    assert not ChatCompletionRequest(**payload, stream=True).cacheable


@pytest.mark.anyio
async def test_overwrite_refreshes_expiration_and_source():
    now = [0]
    cache = AsyncTTLLRUCache(CacheConfig(capacity=1, ttl=1), lambda: now[0])
    await cache.put("a", b"old", "primary")
    now[0] = 0.75
    await cache.put("a", b"new", "backup")
    now[0] = 1.25
    assert await cache.get("a") == (b"new", "backup")
    now[0] = 1.75
    assert await cache.get("a") is None

@pytest.mark.anyio
async def test_expired_recent_entry_evicted_before_live_lru():
    now = [0]
    cache = AsyncTTLLRUCache(CacheConfig(capacity=2, ttl=2), lambda: now[0])
    await cache.put("old", b"a", "one")
    now[0] = 1
    await cache.put("live", b"b", "two")
    await cache.get("old")
    now[0] = 2
    await cache.put("new", b"c", "two")
    assert await cache.get("live") == (b"b", "two")
