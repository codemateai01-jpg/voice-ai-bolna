"""Unit tests for Cartesia TTS adapter."""

from __future__ import annotations

import pytest
import httpx

from app.providers.cartesia_tts import CartesiaTTSAdapter


@pytest.mark.asyncio
async def test_synthesize_stream_yields_audio_chunks() -> None:
    """Adapter streams bytes from HTTP response body."""

    async def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"abc123")

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    adapter = CartesiaTTSAdapter(
        base_url="https://cartesia.test",
        api_key="k",
        voice_id="v1",
        timeout_seconds=3,
        client=client,
    )

    chunks = [chunk async for chunk in adapter.synthesize_stream("hello")]
    assert b"".join(chunks) == b"abc123"
    await adapter.aclose()
