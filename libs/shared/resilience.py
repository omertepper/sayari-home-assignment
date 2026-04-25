import asyncio
import time
from enum import Enum

from sqlalchemy.exc import OperationalError
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

retry_db = AsyncRetrying(
    stop=stop_after_attempt(3),
    wait=wait_exponential_jitter(initial=0.1, max=1.0),
    retry=retry_if_exception_type(OperationalError),
    reraise=True,
)

_retry_openai_cached: AsyncRetrying | None = None


def __getattr__(name: str):
    # Lazy-load openai so that services without it in their extras
    # (e.g. nlp-service) can still import retry_db / CircuitBreaker.
    global _retry_openai_cached
    if name == "retry_openai":
        if _retry_openai_cached is None:
            from openai import APIError, APITimeoutError, RateLimitError

            _retry_openai_cached = AsyncRetrying(
                stop=stop_after_attempt(5),
                wait=wait_exponential_jitter(initial=0.2, max=3.2),
                retry=retry_if_exception_type(
                    (APIError, APITimeoutError, RateLimitError)
                ),
                reraise=True,
            )
        return _retry_openai_cached
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


class CircuitState(Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitBreakerOpen(Exception):
    """Raised when call() is invoked while the breaker is OPEN."""


class CircuitBreaker:
    """Per-dependency circuit breaker. Opens after `failure_threshold` consecutive
    failures, transitions to HALF_OPEN after `reset_timeout_seconds`, and the next
    call is a single probe — success closes, failure re-opens."""

    def __init__(self, failure_threshold: int, reset_timeout_seconds: float):
        self.failure_threshold = failure_threshold
        self.reset_timeout_seconds = reset_timeout_seconds
        self._state = CircuitState.CLOSED
        self._failures = 0
        self._opened_at: float | None = None
        self._lock = asyncio.Lock()

    @property
    def state(self) -> CircuitState:
        return self._state

    async def call(self, coro_func, *args, **kwargs):
        async with self._lock:
            if self._state is CircuitState.OPEN:
                if (
                    self._opened_at is not None
                    and time.monotonic() - self._opened_at >= self.reset_timeout_seconds
                ):
                    self._state = CircuitState.HALF_OPEN
                else:
                    raise CircuitBreakerOpen("circuit breaker is OPEN")
        try:
            result = await coro_func(*args, **kwargs)
        except Exception:
            async with self._lock:
                self._failures += 1
                if (
                    self._state is CircuitState.HALF_OPEN
                    or self._failures >= self.failure_threshold
                ):
                    self._state = CircuitState.OPEN
                    self._opened_at = time.monotonic()
            raise
        else:
            async with self._lock:
                self._failures = 0
                self._state = CircuitState.CLOSED
                self._opened_at = None
            return result
