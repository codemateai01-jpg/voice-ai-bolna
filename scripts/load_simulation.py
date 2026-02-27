#!/usr/bin/env python3
"""Staged local load simulation for orchestration health checks."""

from __future__ import annotations

import argparse
import asyncio
import pathlib
import sys
import time
from dataclasses import dataclass

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.orchestration.session_manager import SessionManager
from app.utils.usage_store import UsageStore


class FakeTelephony:
    """Mock telephony transport for load simulation."""

    def __init__(self) -> None:
        self.frames_sent = 0

    async def send_audio(self, call_id: str, pcm_bytes: bytes) -> None:
        self.frames_sent += 1

    async def end_call(self, call_id: str) -> None:
        return None

    async def iter_events(self):
        while False:
            yield None


class FakeSTT:
    async def transcribe(self, audio_pcm: bytes) -> str:
        await asyncio.sleep(0.001)
        return "user utterance"


class FakeLLM:
    async def complete(self, messages: list[dict[str, str]]) -> str:
        await asyncio.sleep(0.001)
        return "assistant response"


class FakeTTS:
    async def synthesize_stream(self, text: str):
        for _ in range(2):
            await asyncio.sleep(0.001)
            yield b"pcm"


@dataclass
class Stage:
    concurrency: int
    duration_seconds: int


async def run_stage(stage: Stage) -> dict[str, float]:
    telephony = FakeTelephony()
    usage_store = UsageStore("data/load_sim_usage.db")
    manager = SessionManager(
        telephony=telephony,  # type: ignore[arg-type]
        stt=FakeSTT(),  # type: ignore[arg-type]
        tts=FakeTTS(),  # type: ignore[arg-type]
        llm=FakeLLM(),  # type: ignore[arg-type]
        max_concurrent_calls=max(50, stage.concurrency),
        max_concurrency_per_campaign=max(50, stage.concurrency),
        max_calls_per_minute_per_campaign=2000,
        max_call_duration_seconds=900,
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
    await manager.start_background_tasks()

    for i in range(stage.concurrency):
        await manager.create_session(f"call-{i}")

    started = time.perf_counter()
    rounds = 0
    while (time.perf_counter() - started) < stage.duration_seconds:
        rounds += 1
        await asyncio.gather(
            *(
                manager.process_audio_chunk(f"call-{i}", b"pcm")
                for i in range(stage.concurrency)
            )
        )

    elapsed = time.perf_counter() - started
    snapshot = manager.metrics_snapshot()
    await manager.stop_background_tasks()
    return {
        "concurrency": float(stage.concurrency),
        "duration_seconds": float(stage.duration_seconds),
        "elapsed_seconds": elapsed,
        "rounds": float(rounds),
        "frames_sent": float(telephony.frames_sent),
        "memory_rss_mb": float(snapshot["memory_rss_bytes"]) / (1024 * 1024),
        "event_loop_lag_ms": float(snapshot["event_loop_lag_seconds"]) * 1000,
    }


async def main() -> None:
    parser = argparse.ArgumentParser(description="Run local orchestration load simulation")
    parser.add_argument(
        "--plan",
        default="50x600,100x600,200x300",
        help="CSV plan format: concurrencyxduration_seconds",
    )
    args = parser.parse_args()

    stages: list[Stage] = []
    for part in args.plan.split(","):
        c_str, d_str = part.split("x")
        stages.append(Stage(concurrency=int(c_str), duration_seconds=int(d_str)))

    for idx, stage in enumerate(stages, start=1):
        result = await run_stage(stage)
        print(
            f"stage={idx} concurrency={int(result['concurrency'])} duration={int(result['duration_seconds'])}s "
            f"elapsed={result['elapsed_seconds']:.2f}s rounds={int(result['rounds'])} "
            f"frames={int(result['frames_sent'])} memory_mb={result['memory_rss_mb']:.2f} "
            f"loop_lag_ms={result['event_loop_lag_ms']:.2f}"
        )


if __name__ == "__main__":
    asyncio.run(main())
