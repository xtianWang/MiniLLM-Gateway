from minillm_gateway.circuit_breaker import CircuitBreaker, State
from minillm_gateway.config import CircuitBreakerConfig


def test_generation_and_concurrent_probes():
    clock = [0]
    cb = CircuitBreaker(
        CircuitBreakerConfig(
            failure_threshold=1, recovery_timeout=1, half_open_max_calls=2
        ),
        lambda: clock[0],
    )
    first = cb.acquire()
    cb.finish(first, False)
    assert cb.state == State.OPEN and cb.acquire() is None
    cb.finish(first, True)
    assert cb.state == State.OPEN
    clock[0] += 1
    a, b = cb.acquire(), cb.acquire()
    assert cb.state == State.HALF_OPEN and cb.acquire() is None
    cb.finish(a, True)
    assert cb.acquire() is None
    cb.finish(b, False)
    assert cb.state == State.OPEN
    clock[0] += 1
    probe = cb.acquire()
    cb.finish(probe, None)
    a, b = cb.acquire(), cb.acquire()
    cb.finish(a, True)
    cb.finish(b, True)
    assert cb.state == State.CLOSED
