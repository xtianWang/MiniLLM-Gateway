"""Generation tickets prevent stale in-flight results changing a newer circuit."""

import time
from collections.abc import Callable
from enum import StrEnum

from .config import CircuitBreakerConfig, UpstreamConfig


class State(StrEnum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitBreaker:
    """Synchronous transitions are atomic within the gateway event loop."""

    def __init__(self, config: CircuitBreakerConfig, clock: Callable = time.monotonic):
        self.config = config
        self.clock = clock
        self.state = State.CLOSED
        self.generation = 0
        self.failures = 0
        self.probes = 0
        self.successes = 0
        self.opened = 0.0

    def transition(self, state: State):
        self.state = state
        self.generation += 1
        self.failures = self.probes = self.successes = 0
        if state == State.OPEN:
            self.opened = self.clock()

    def acquire(self) -> int | None:
        if self.state == State.OPEN:
            if self.clock() - self.opened < self.config.recovery_timeout:
                return None
            self.transition(State.HALF_OPEN)
        if self.state == State.HALF_OPEN:
            if self.probes + self.successes >= self.config.half_open_max_calls:
                return None
            self.probes += 1
        return self.generation

    def finish(self, ticket: int, success: bool | None):
        if ticket != self.generation:
            return
        if self.state == State.HALF_OPEN:
            self.probes -= 1
            if success is False:
                self.transition(State.OPEN)
            elif success:
                self.successes += 1
                if self.successes == self.config.half_open_max_calls:
                    self.transition(State.CLOSED)
        elif success is True:
            self.failures = 0
        elif success is False:
            self.failures += 1
            if self.failures >= self.config.failure_threshold:
                self.transition(State.OPEN)


class CircuitBreakerRegistry:
    def __init__(self, upstreams: list[UpstreamConfig], config: CircuitBreakerConfig):
        self.circuits = {up.name: CircuitBreaker(config) for up in upstreams}

    def states(self) -> dict[str, str]:
        return {name: circuit.state.value for name, circuit in self.circuits.items()}
