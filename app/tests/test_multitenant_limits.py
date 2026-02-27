"""Tests for multi-tenant campaign isolation controls."""

from __future__ import annotations

import pytest

from app.orchestration.session_manager import SessionManager
from app.utils.usage_store import UsageStore


class FakeTelephony:
    def __init__(self) -> None:
        self.ended_calls = 0

    async def send_audio(self, call_id: str, pcm_bytes: bytes) -> None:
        return None

    async def end_call(self, call_id: str) -> None:
        self.ended_calls += 1

    async def iter_events(self):
        while False:
            yield None


class FakeSTT:
    async def transcribe(self, audio_pcm: bytes) -> str:
        return "ok"


class FakeLLM:
    async def complete(self, messages: list[dict[str, str]]) -> str:
        return "ok"


class FakeTTS:
    async def synthesize_stream(self, text: str):
        yield b"pcm"


@pytest.mark.asyncio
async def test_campaign_concurrency_limit_rejects_extra_calls(tmp_path) -> None:
    telephony = FakeTelephony()
    manager = SessionManager(
        telephony=telephony,  # type: ignore[arg-type]
        stt=FakeSTT(),  # type: ignore[arg-type]
        tts=FakeTTS(),  # type: ignore[arg-type]
        llm=FakeLLM(),  # type: ignore[arg-type]
        max_concurrent_calls=10,
        max_concurrency_per_campaign=1,
        max_calls_per_minute_per_campaign=10,
        max_call_duration_seconds=300,
        max_tokens_per_call=4000,
        max_cost_per_call_usd=1,
        cost_input_per_1k_tokens_usd=0.00059,
        cost_output_per_1k_tokens_usd=0.00079,
        cost_stt_per_minute_usd=0.01,
        cost_tts_per_minute_usd=0.03,
        cost_telephony_per_minute_usd=0.02,
        usage_store=UsageStore(str(tmp_path / "usage.db")),
        circuit_failure_threshold=3,
        circuit_recovery_seconds=1,
    )

    await manager.create_session("c1", tenant_id="t1", campaign_id="camp-a")
    await manager.create_session("c2", tenant_id="t1", campaign_id="camp-a")

    snapshot = manager.metrics_snapshot()
    assert snapshot["active_sessions"] == 1
    assert snapshot["dropped_calls"] == 1
    assert telephony.ended_calls == 1
