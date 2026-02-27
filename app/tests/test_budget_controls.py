"""Tests for token/cost guardrails and aggregate metrics."""

from __future__ import annotations

import asyncio

import pytest

from app.orchestration.session_manager import SessionManager
from app.utils.usage_store import UsageStore


class FakeTelephony:
    """Telephony mock for budget-control tests."""

    def __init__(self) -> None:
        self.sent_audio = 0
        self.ended_calls = 0

    async def send_audio(self, call_id: str, pcm_bytes: bytes) -> None:
        self.sent_audio += 1

    async def end_call(self, call_id: str) -> None:
        self.ended_calls += 1

    async def iter_events(self):
        while False:
            yield None


class FakeSTT:
    """STT mock."""

    async def transcribe(self, audio_pcm: bytes) -> str:
        await asyncio.sleep(0)
        return "this transcript is intentionally long"


class FakeLLM:
    """LLM mock."""

    async def complete(self, messages: list[dict[str, str]]) -> str:
        await asyncio.sleep(0)
        return "assistant output"


class FakeTTS:
    """TTS mock."""

    async def synthesize_stream(self, text: str):
        await asyncio.sleep(0)
        yield b"audio"


@pytest.mark.asyncio
async def test_token_cap_triggers_auto_hangup(tmp_path) -> None:
    """Calls are dropped when per-call token budget is exceeded."""

    telephony = FakeTelephony()
    usage_store = UsageStore(str(tmp_path / "usage_1.db"))
    manager = SessionManager(
        telephony=telephony,  # type: ignore[arg-type]
        stt=FakeSTT(),  # type: ignore[arg-type]
        tts=FakeTTS(),  # type: ignore[arg-type]
        llm=FakeLLM(),  # type: ignore[arg-type]
        max_concurrent_calls=10,
        max_concurrency_per_campaign=10,
        max_calls_per_minute_per_campaign=30,
        max_call_duration_seconds=300,
        max_tokens_per_call=3,
        max_cost_per_call_usd=10,
        cost_input_per_1k_tokens_usd=0.00059,
        cost_output_per_1k_tokens_usd=0.00079,
        cost_stt_per_minute_usd=0.01,
        cost_tts_per_minute_usd=0.03,
        cost_telephony_per_minute_usd=0.02,
        usage_store=usage_store,
        circuit_failure_threshold=3,
        circuit_recovery_seconds=1,
    )

    await manager.create_session("call-1")
    await manager.process_audio_chunk("call-1", b"pcm")

    snapshot = manager.metrics_snapshot()
    assert snapshot["active_sessions"] == 0
    assert snapshot["dropped_calls"] == 1
    assert telephony.ended_calls == 1


@pytest.mark.asyncio
async def test_metrics_include_aggregate_token_stats(tmp_path) -> None:
    """Global and rolling token metrics are populated without call-id labels."""

    telephony = FakeTelephony()
    usage_store = UsageStore(str(tmp_path / "usage_2.db"))
    manager = SessionManager(
        telephony=telephony,  # type: ignore[arg-type]
        stt=FakeSTT(),  # type: ignore[arg-type]
        tts=FakeTTS(),  # type: ignore[arg-type]
        llm=FakeLLM(),  # type: ignore[arg-type]
        max_concurrent_calls=10,
        max_concurrency_per_campaign=10,
        max_calls_per_minute_per_campaign=30,
        max_call_duration_seconds=300,
        max_tokens_per_call=4000,
        max_cost_per_call_usd=10,
        cost_input_per_1k_tokens_usd=0.00059,
        cost_output_per_1k_tokens_usd=0.00079,
        cost_stt_per_minute_usd=0.01,
        cost_tts_per_minute_usd=0.03,
        cost_telephony_per_minute_usd=0.02,
        usage_store=usage_store,
        circuit_failure_threshold=3,
        circuit_recovery_seconds=1,
    )

    await manager.create_session("call-2")
    await manager.process_audio_chunk("call-2", b"pcm")
    await manager.end_session("call-2")

    snapshot = manager.metrics_snapshot()
    assert snapshot["completed_calls"] == 1
    assert snapshot["llm_tokens_total_global"] > 0
    assert snapshot["llm_tokens_total_rolling_1m"] > 0
    assert snapshot["avg_tokens_per_call"] > 0
    assert snapshot["p95_tokens_per_call"] > 0
