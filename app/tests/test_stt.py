"""Unit tests for Sarvam STT adapter."""

from __future__ import annotations

import pytest
import httpx

from app.providers.sarvam_stt import SarvamSTTAdapter


@pytest.mark.asyncio
async def test_transcribe_returns_text() -> None:
    """Adapter extracts text field from API response."""

    async def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"text": "hello from stt"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    adapter = SarvamSTTAdapter(
        base_url="https://sarvam.test",
        api_key="k",
        language_code="en-IN",
        timeout_seconds=3,
        client=client,
    )

    text = await adapter.transcribe(b"pcm")
    assert text == "hello from stt"
    await adapter.aclose()
