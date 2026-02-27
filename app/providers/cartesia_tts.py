"""Cartesia text-to-speech adapter with streaming synthesis."""

from __future__ import annotations

from collections.abc import AsyncIterator

import httpx


class CartesiaTTSAdapter:
    """Text-to-speech adapter for Cartesia APIs."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        voice_id: str,
        timeout_seconds: float,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._voice_id = voice_id
        self._client = client or httpx.AsyncClient(
            timeout=timeout_seconds,
            headers={"Authorization": f"Bearer {api_key}"},
        )

    async def synthesize_stream(self, text: str) -> AsyncIterator[bytes]:
        """Yield PCM chunks for the given text."""

        async with self._client.stream(
            "POST",
            f"{self._base_url}/tts/stream",
            json={"text": text, "voice_id": self._voice_id, "format": "pcm16"},
        ) as response:
            response.raise_for_status()
            async for chunk in response.aiter_bytes():
                if chunk:
                    yield chunk

    async def aclose(self) -> None:
        """Close underlying HTTP resources."""

        await self._client.aclose()
