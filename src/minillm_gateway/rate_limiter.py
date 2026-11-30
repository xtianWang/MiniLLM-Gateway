import asyncio
import math
import time
from collections import OrderedDict
from collections.abc import Callable

from .config import RateLimitConfig


class TokenBucketRateLimiter:
    def __init__(self, config: RateLimitConfig, clock: Callable = time.monotonic):
        self.config = config
        self.clock = clock
        self.lock = asyncio.Lock()
        self.buckets = OrderedDict()

    async def acquire(self, key: str = "anonymous") -> tuple[bool, int]:
        async with self.lock:
            now = self.clock()
            capacity = self.config.capacity
            rate = self.config.refill_rate
            # After a full refill interval, recreating a bucket is equivalent.
            while self.buckets:
                _, last = next(iter(self.buckets.values()))
                if now - last < capacity / rate:
                    break
                self.buckets.popitem(last=False)
            balance, last = self.buckets.pop(key, (capacity, now))
            balance = min(capacity, balance + (now - last) * rate)
            allowed = balance >= 1
            self.buckets[key] = (balance - int(allowed), now)
            return allowed, 0 if allowed else math.ceil((1 - balance) / rate)
