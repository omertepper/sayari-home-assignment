"""Unit tests for libs/shared/resilience.py:CircuitBreaker.

No integration stack needed; the module-level Docker check in conftest.py
will skip these if Docker is unreachable, but that's an acceptable shared cost
with the rest of the test suite."""
from __future__ import annotations

import asyncio

import pytest

from libs.shared.resilience import CircuitBreaker, CircuitBreakerOpen, CircuitState


async def test_opens_after_threshold_and_short_circuits():
    breaker = CircuitBreaker(failure_threshold=2, reset_timeout_seconds=0.1)

    calls = 0

    async def failing():
        nonlocal calls
        calls += 1
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        await breaker.call(failing)
    assert breaker.state is CircuitState.CLOSED

    with pytest.raises(RuntimeError):
        await breaker.call(failing)
    assert breaker.state is CircuitState.OPEN

    # Subsequent call short-circuits without invoking the wrapped function.
    with pytest.raises(CircuitBreakerOpen):
        await breaker.call(failing)
    assert calls == 2, f"expected wrapped function not invoked while OPEN; got {calls} calls"


async def test_half_open_success_closes():
    breaker = CircuitBreaker(failure_threshold=2, reset_timeout_seconds=0.1)

    async def failing():
        raise RuntimeError("boom")

    async def succeeding():
        return "ok"

    for _ in range(2):
        with pytest.raises(RuntimeError):
            await breaker.call(failing)
    assert breaker.state is CircuitState.OPEN

    await asyncio.sleep(0.15)

    assert await breaker.call(succeeding) == "ok"
    assert breaker.state is CircuitState.CLOSED


async def test_half_open_failure_reopens():
    breaker = CircuitBreaker(failure_threshold=2, reset_timeout_seconds=0.1)

    async def failing():
        raise RuntimeError("boom")

    for _ in range(2):
        with pytest.raises(RuntimeError):
            await breaker.call(failing)
    assert breaker.state is CircuitState.OPEN

    await asyncio.sleep(0.15)

    with pytest.raises(RuntimeError):
        await breaker.call(failing)
    assert breaker.state is CircuitState.OPEN


async def test_success_resets_failure_counter():
    # Long reset timeout so we can't accidentally rely on time-based recovery.
    breaker = CircuitBreaker(failure_threshold=2, reset_timeout_seconds=10.0)

    async def failing():
        raise RuntimeError("boom")

    async def succeeding():
        return "ok"

    with pytest.raises(RuntimeError):
        await breaker.call(failing)

    assert await breaker.call(succeeding) == "ok"
    assert breaker.state is CircuitState.CLOSED

    # If the success above reset the counter, one more failure must not open.
    with pytest.raises(RuntimeError):
        await breaker.call(failing)
    assert breaker.state is CircuitState.CLOSED
