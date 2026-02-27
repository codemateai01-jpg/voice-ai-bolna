"""Async stress test for orchestration concurrency behavior."""

from __future__ import annotations

import asyncio
import tracemalloc

import pytest

from app.orchestration.session_manager import SessionManager
from app.utils.usage_store import UsageStore


class FakeTelephony:
    """Minimal telephony mock collecting outbound audio writes."""

    def __init__(self) -> None:
        self.sent_audio: list[tuple[str, bytes]] = []

    async def send_audio(self, call_id: str, pcm_bytes: bytes) -> None:
        self.sent_audio.append((call_id, pcm_bytes))

    async def end_call(self, call_id: str) -> None:
        return None

    async def iter_events(self):
        while False:
            yield None


class FakeSTT:
    """Mock STT that yields deterministic text quickly."""

    async def transcribe(self, audio_pcm: bytes) -> str:
        await asyncio.sleep(0.001)
        return f"user:{len(audio_pcm)}"


class FakeLLM:
    """Mock LLM response generator."""

    async def complete(self, messages: list[dict[str, str]]) -> str:
        await asyncio.sleep(0.001)
        return f"assistant:{len(messages)}"


class FakeTTS:
    """Mock TTS stream generator."""

    async def synthesize_stream(self, text: str):
        for i in range(2):
            await asyncio.sleep(0.001)
            yield f"audio-{i}-{text}".encode("utf-8")


@pytest.mark.asyncio
async def test_stress_50_concurrent_sessions_no_event_loop_blocking(tmp_path) -> None:
    """Run 50 sessions concurrently and assert loop health and bounded memory."""

    telephony = FakeTelephony()
    usage_store = UsageStore(str(tmp_path / "usage.db"))
    manager = SessionManager(
        telephony=telephony,  # type: ignore[arg-type]
        stt=FakeSTT(),  # type: ignore[arg-type]
        tts=FakeTTS(),  # type: ignore[arg-type]
        llm=FakeLLM(),  # type: ignore[arg-type]
        max_concurrent_calls=100,
        max_concurrency_per_campaign=100,
        max_calls_per_minute_per_campaign=500,
        max_call_duration_seconds=300,
        max_tokens_per_call=4000,
        max_cost_per_call_usd=0.15,
        cost_input_per_1k_tokens_usd=0.00059,
        cost_output_per_1k_tokens_usd=0.00079,
        cost_stt_per_minute_usd=0.01,
        cost_tts_per_minute_usd=0.03,
        cost_telephony_per_minute_usd=0.02,
        usage_store=usage_store,
        circuit_failure_threshold=3,
        circuit_recovery_seconds=1,
    )

    for i in range(50):
        await manager.create_session(f"call-{i}")

    max_loop_delay = 0.0
    running = True

    async def ticker() -> None:
        nonlocal max_loop_delay
        while running:
            before = asyncio.get_running_loop().time()
            await asyncio.sleep(0.005)
            delay = asyncio.get_running_loop().time() - before - 0.005
            max_loop_delay = max(max_loop_delay, delay)

    tracemalloc.start()
    task = asyncio.create_task(ticker())
    try:
        await asyncio.gather(
            *(
                manager.process_audio_chunk(f"call-{i}", b"pcm-audio")
                for i in range(50)
            )
        )
    finally:
        running = False
        await task

    _current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    assert len(telephony.sent_audio) == 100
    assert max_loop_delay < 0.2
    assert peak < 80 * 1024 * 1024
