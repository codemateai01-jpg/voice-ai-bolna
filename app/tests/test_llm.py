"""Unit tests for Groq Llama adapter."""

from __future__ import annotations

import pytest
import httpx

from app.providers.groq_llama import GroqLlamaAdapter


@pytest.mark.asyncio
async def test_complete_returns_message_text() -> None:
    """Adapter returns assistant content from completion response."""

    async def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "hello from llm"}}]},
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    adapter = GroqLlamaAdapter(
        base_url="https://groq.test",
        api_key="k",
        model="llama-3.3-70b-versatile",
        timeout_seconds=3,
        client=client,
    )

    out = await adapter.complete([{"role": "user", "content": "hi"}])
    assert out == "hello from llm"
    await adapter.aclose()


def test_batch_messages_preserves_system_and_recent_turns() -> None:
    """Batching keeps first system prompt and latest turns."""

    adapter = GroqLlamaAdapter(
        base_url="https://groq.test",
        api_key="k",
        model="llama",
        timeout_seconds=3,
        max_context_messages=4,
        client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200))),
    )
    messages = [{"role": "system", "content": "s"}] + [
        {"role": "user", "content": str(i)} for i in range(10)
    ]

    batched = adapter._batch_messages(messages)
    assert batched[0]["role"] == "system"
    assert len(batched) == 4
