"""Sarvam streaming STT provider adapter."""

from __future__ import annotations

from collections.abc import AsyncIterator

import httpx


class SarvamSTTAdapter:
    """Speech-to-text adapter for Sarvam APIs."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        language_code: str,
        timeout_seconds: float,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._language_code = language_code
        self._client = client or httpx.AsyncClient(
            timeout=timeout_seconds,
            headers={"x-api-key": api_key},
        )

    async def transcribe(self, audio_pcm: bytes) -> str:
        """Return best transcript for one audio chunk."""

        response = await self._client.post(
            f"{self._base_url}/speech-to-text",
            files={"audio": ("audio.pcm", audio_pcm, "audio/L16")},
            data={"language_code": self._language_code},
        )
        response.raise_for_status()
        return str(response.json().get("text", ""))

    async def transcribe_stream(self, chunks: AsyncIterator[bytes]) -> AsyncIterator[str]:
        """Yield transcript updates for each incoming audio chunk."""

        async for chunk in chunks:
            text = await self.transcribe(chunk)
            if text:
                yield text

    async def aclose(self) -> None:
        """Close underlying HTTP resources."""

        await self._client.aclose()
