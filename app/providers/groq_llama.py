"""Groq Llama 70B adapter with token-batch friendly context management."""

from __future__ import annotations

from collections.abc import Sequence

import httpx


class GroqLlamaAdapter:
    """LLM adapter targeting Groq chat completion APIs."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        model: str,
        timeout_seconds: float,
        max_context_messages: int = 12,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._model = model
        self._max_context_messages = max_context_messages
        self._client = client or httpx.AsyncClient(
            timeout=timeout_seconds,
            headers={"Authorization": f"Bearer {api_key}"},
        )

    def _batch_messages(self, messages: Sequence[dict[str, str]]) -> list[dict[str, str]]:
        """Trim context to preserve latency for realtime turn-taking."""

        if len(messages) <= self._max_context_messages:
            return list(messages)
        head = messages[:1]
        tail = messages[-(self._max_context_messages - 1) :]
        return [*head, *tail]

    async def complete(self, messages: Sequence[dict[str, str]]) -> str:
        """Generate assistant response for batched chat messages."""

        payload = {
            "model": self._model,
            "messages": self._batch_messages(messages),
            "temperature": 0.2,
            "stream": False,
        }
        response = await self._client.post(f"{self._base_url}/chat/completions", json=payload)
        response.raise_for_status()
        data = response.json()
        return str(data["choices"][0]["message"]["content"])

    async def aclose(self) -> None:
        """Close underlying HTTP resources."""

        await self._client.aclose()
