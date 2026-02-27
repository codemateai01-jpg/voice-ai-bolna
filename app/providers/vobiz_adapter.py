"""Vobiz telephony provider adapter with async call control primitives."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import httpx


@dataclass(frozen=True)
class CallEvent:
    """Represents an inbound telephony event."""

    call_id: str
    event_type: str
    payload: dict[str, Any]
    tenant_id: str = "default"
    campaign_id: str = "default"


class VobizAdapter:
    """Adapter for Vobiz telephony APIs and SIP event feeds."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        sip_domain: str,
        timeout_seconds: float,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._sip_domain = sip_domain
        self._client = client or httpx.AsyncClient(
            timeout=timeout_seconds,
            headers={"Authorization": f"Bearer {api_key}"},
        )
        self._event_queue: asyncio.Queue[CallEvent] = asyncio.Queue()

    @property
    def sip_domain(self) -> str:
        """Configured SIP domain for the adapter."""

        return self._sip_domain

    async def start_call(self, to_number: str, from_number: str) -> str:
        """Create an outbound call and return provider call id."""

        response = await self._client.post(
            f"{self._base_url}/calls",
            json={"to": to_number, "from": from_number, "transport": "sip"},
        )
        response.raise_for_status()
        body = response.json()
        return str(body["call_id"])

    async def end_call(self, call_id: str) -> None:
        """Hang up a live call."""

        response = await self._client.post(f"{self._base_url}/calls/{call_id}/hangup")
        response.raise_for_status()

    async def send_audio(self, call_id: str, pcm_bytes: bytes) -> None:
        """Send PCM audio frame to telephony stream."""

        response = await self._client.post(
            f"{self._base_url}/calls/{call_id}/audio",
            content=pcm_bytes,
            headers={"Content-Type": "audio/L16"},
        )
        response.raise_for_status()

    async def push_event(self, event: CallEvent) -> None:
        """Inject call events from webhook/SIP receiver into adapter queue."""

        await self._event_queue.put(event)

    async def iter_events(self) -> AsyncIterator[CallEvent]:
        """Consume incoming call events as an async stream."""

        while True:
            yield await self._event_queue.get()

    async def aclose(self) -> None:
        """Close underlying HTTP resources."""

        await self._client.aclose()
