"""Tests for async circuit breaker behavior."""

from __future__ import annotations

import asyncio

import pytest

from app.utils.async_helpers import AsyncCircuitBreaker, CircuitOpenError


@pytest.mark.asyncio
async def test_circuit_opens_after_threshold() -> None:
    """Breaker transitions to open after repeated failures."""

    breaker = AsyncCircuitBreaker(failure_threshold=2, recovery_timeout_seconds=10)

    async def fail() -> None:
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        await breaker.call(fail)
    with pytest.raises(RuntimeError):
        await breaker.call(fail)
    with pytest.raises(CircuitOpenError):
        await breaker.call(fail)


@pytest.mark.asyncio
async def test_circuit_recovers_after_timeout() -> None:
    """Open circuit allows trial call after timeout window."""

    breaker = AsyncCircuitBreaker(failure_threshold=1, recovery_timeout_seconds=0.01)

    async def fail() -> None:
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        await breaker.call(fail)

    await asyncio.sleep(0.02)

    async def ok() -> str:
        return "ok"

    assert await breaker.call(ok) == "ok"
