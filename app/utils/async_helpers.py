"""Async helpers for bounded concurrency and resilient retries."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import TypeVar

T = TypeVar("T")


class CircuitOpenError(RuntimeError):
    """Raised when a circuit breaker is open and calls are blocked."""


class BoundedExecutor:
    """Wrap tasks with a semaphore to limit concurrent workload."""

    def __init__(self, limit: int) -> None:
        self._semaphore = asyncio.Semaphore(limit)

    async def run(self, func: Callable[[], Awaitable[T]]) -> T:
        async with self._semaphore:
            return await func()


async def retry_async(
    func: Callable[[], Awaitable[T]],
    *,
    retries: int = 3,
    backoff_seconds: float = 0.25,
) -> T:
    """Run async function with fixed backoff retries."""

    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            return await func()
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            if attempt == retries:
                break
            await asyncio.sleep(backoff_seconds * attempt)
    assert last_error is not None
    raise last_error


class AsyncCircuitBreaker:
    """Simple async circuit breaker with closed/open/half-open behavior."""

    def __init__(
        self,
        *,
        failure_threshold: int = 5,
        recovery_timeout_seconds: float = 10.0,
    ) -> None:
        self._failure_threshold = failure_threshold
        self._recovery_timeout_seconds = recovery_timeout_seconds
        self._failure_count = 0
        self._state = "closed"
        self._opened_at_monotonic = 0.0
        self._lock = asyncio.Lock()

    @property
    def state(self) -> str:
        """Return current state for metrics."""

        return self._state

    async def call(self, func: Callable[[], Awaitable[T]]) -> T:
        """Execute call if circuit allows it, otherwise raise CircuitOpenError."""

        async with self._lock:
            if self._state == "open":
                elapsed = time.monotonic() - self._opened_at_monotonic
                if elapsed < self._recovery_timeout_seconds:
                    raise CircuitOpenError("circuit is open")
                self._state = "half-open"
        try:
            result = await func()
        except Exception:  # noqa: BLE001
            await self._on_failure()
            raise
        await self._on_success()
        return result

    async def iterate(self, stream: AsyncIterator[T]) -> AsyncIterator[T]:
        """Wrap async iterator so each step goes through the circuit."""

        while True:
            try:
                item = await self.call(lambda: stream.__anext__())
            except StopAsyncIteration:
                break
            yield item

    async def _on_success(self) -> None:
        async with self._lock:
            self._state = "closed"
            self._failure_count = 0

    async def _on_failure(self) -> None:
        async with self._lock:
            self._failure_count += 1
            if self._failure_count >= self._failure_threshold:
                self._state = "open"
                self._opened_at_monotonic = time.monotonic()
