"""Security helpers for admin auth and signed webhook validation."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import time
from dataclasses import dataclass


@dataclass(frozen=True)
class WebhookValidationConfig:
    """Configuration for webhook signature and replay validation."""

    secret: str
    replay_window_seconds: int


class WebhookValidationError(ValueError):
    """Raised when webhook signature or timestamp is invalid."""


class WebhookValidator:
    """Validates HMAC signatures and anti-replay timestamps."""

    def __init__(self, config: WebhookValidationConfig) -> None:
        self._config = config

    def build_signature(self, timestamp: str, body: bytes) -> str:
        """Build expected hex digest for timestamped body payload."""

        payload = timestamp.encode("utf-8") + b"." + body
        digest = hmac.new(
            self._config.secret.encode("utf-8"),
            payload,
            hashlib.sha256,
        ).hexdigest()
        return digest

    def validate(self, *, timestamp: str, signature: str, body: bytes) -> None:
        """Validate timestamp freshness and signature integrity."""

        if not timestamp or not signature:
            raise WebhookValidationError("missing signature headers")

        try:
            ts = int(timestamp)
        except ValueError as exc:
            raise WebhookValidationError("invalid timestamp") from exc

        now = int(time.time())
        if abs(now - ts) > self._config.replay_window_seconds:
            raise WebhookValidationError("timestamp outside replay window")

        expected = self.build_signature(timestamp, body)
        if not hmac.compare_digest(expected, signature):
            raise WebhookValidationError("signature mismatch")


class EventDeduplicator:
    """In-memory idempotency guard with TTL eviction."""

    def __init__(self, *, ttl_seconds: int) -> None:
        self._ttl_seconds = ttl_seconds
        self._seen: dict[str, float] = {}
        self._lock = asyncio.Lock()

    async def check_and_mark(self, event_id: str) -> bool:
        """Return True if event is duplicate, False otherwise and mark it."""

        if not event_id:
            return False
        now = time.monotonic()
        async with self._lock:
            expired = [k for k, expiry in self._seen.items() if expiry < now]
            for key in expired:
                self._seen.pop(key, None)

            expiry = self._seen.get(event_id)
            if expiry is not None and expiry >= now:
                return True
            self._seen[event_id] = now + self._ttl_seconds
            return False
