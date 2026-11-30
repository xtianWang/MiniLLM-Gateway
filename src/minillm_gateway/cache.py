import asyncio
import hashlib
import json
import time
from collections import OrderedDict
from collections.abc import Callable

from .config import CacheConfig
from .models import ChatCompletionRequest


def cache_key(request: ChatCompletionRequest) -> str:
    fields = request.model_dump(include={"model", "messages", "max_tokens"})
    data = json.dumps(fields, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(data).hexdigest()


class AsyncTTLLRUCache:
    def __init__(self, config: CacheConfig, clock: Callable = time.monotonic):
        self.config = config
        self.clock = clock
        self.lock = asyncio.Lock()
        self.entries: OrderedDict[str, tuple[float, bytes, str]] = OrderedDict()

    async def get(self, key: str) -> tuple[bytes, str] | None:
        async with self.lock:
            entry = self.entries.get(key)
            if entry is None:
                return None
            deadline, body, source = entry
            if deadline <= self.clock():
                del self.entries[key]
                return None
            self.entries.move_to_end(key)
            return body, source

    async def put(self, key: str, body: bytes, source: str):
        async with self.lock:
            now = self.clock()
            self.entries[key] = (now + self.config.ttl, body, source)
            self.entries.move_to_end(key)
            if len(self.entries) > self.config.capacity:
                victim = next((k for k, entry in self.entries.items() if entry[0] <= now),
                              next(iter(self.entries)))
                del self.entries[victim]


class Singleflight:
    """Share one producer per key on the gateway event loop."""

    def __init__(self):
        self.pending = {}

    async def run(self, key, produce, joined):
        if key in self.pending:
            joined()
            future = self.pending[key]
            await asyncio.wait([future])  # Follower cancellation leaves the producer running.
            return future.result()
        future = self.pending[key] = asyncio.get_running_loop().create_future()
        try:
            result = await produce()
            future.set_result(result)
            return result
        except asyncio.CancelledError:
            future.cancel()
            raise
        except BaseException as error:
            future.set_exception(error)
            future.exception()  # Observe it even when there are no followers.
            raise
        finally:
            del self.pending[key]
