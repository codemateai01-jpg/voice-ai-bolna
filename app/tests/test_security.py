"""Security tests for webhook signature and replay controls."""

from __future__ import annotations

import asyncio
import time

import pytest

from app.utils.security import (
    EventDeduplicator,
    WebhookValidationConfig,
    WebhookValidationError,
    WebhookValidator,
)


def test_webhook_validator_accepts_valid_signature() -> None:
    """Validator accepts correctly signed timestamped payloads."""

    validator = WebhookValidator(
        WebhookValidationConfig(secret="secret", replay_window_seconds=300)
    )
    body = b'{"ok":true}'
    timestamp = str(int(time.time()))
    signature = validator.build_signature(timestamp, body)
    validator.validate(timestamp=timestamp, signature=signature, body=body)


def test_webhook_validator_rejects_bad_signature() -> None:
    """Validator rejects tampered signatures."""

    validator = WebhookValidator(
        WebhookValidationConfig(secret="secret", replay_window_seconds=300)
    )
    body = b'{"ok":true}'
    timestamp = str(int(time.time()))
    with pytest.raises(WebhookValidationError):
        validator.validate(timestamp=timestamp, signature="bad", body=body)


@pytest.mark.asyncio
async def test_event_deduplicator_flags_repeated_event() -> None:
    """Deduplicator returns True for repeated ids in the TTL window."""

    dedupe = EventDeduplicator(ttl_seconds=5)
    assert await dedupe.check_and_mark("evt-1") is False
    assert await dedupe.check_and_mark("evt-1") is True


@pytest.mark.asyncio
async def test_event_deduplicator_expires_ids() -> None:
    """Deduplicator allows reprocessing after TTL expiry."""

    dedupe = EventDeduplicator(ttl_seconds=1)
    assert await dedupe.check_and_mark("evt-2") is False
    await asyncio.sleep(1.05)
    assert await dedupe.check_and_mark("evt-2") is False
