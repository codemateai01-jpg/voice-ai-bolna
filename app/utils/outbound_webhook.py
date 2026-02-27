"""Outbound webhook dispatcher for call lifecycle events."""

from __future__ import annotations

import logging
from typing import Any

import httpx

logger = logging.getLogger(__name__)


class OutboundWebhookDispatcher:
    """Send call events to external webhook receiver."""

    def __init__(self, *, url: str, secret: str, timeout_seconds: float = 10.0) -> None:
        self._url = url.strip()
        self._secret = secret
        self._client = httpx.AsyncClient(timeout=timeout_seconds)

    @property
    def enabled(self) -> bool:
        """Whether outbound webhook delivery is configured."""

        return bool(self._url)

    async def send(self, payload: dict[str, Any]) -> None:
        """Best-effort dispatch; errors are logged and swallowed."""

        if not self.enabled:
            return
        try:
            response = await self._client.post(
                self._url,
                json=payload,
                headers={"X-Webhook-Secret": self._secret, "Content-Type": "application/json"},
            )
            response.raise_for_status()
        except Exception:  # noqa: BLE001
            logger.exception("outbound_webhook_failed")

    async def aclose(self) -> None:
        """Close HTTP resources."""

        await self._client.aclose()
