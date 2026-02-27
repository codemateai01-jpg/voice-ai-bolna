"""Call session lifecycle and realtime media orchestration."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any

from app.providers.cartesia_tts import CartesiaTTSAdapter
from app.providers.groq_llama import GroqLlamaAdapter
from app.providers.sarvam_stt import SarvamSTTAdapter
from app.providers.vobiz_adapter import VobizAdapter
from app.utils.async_helpers import (
    AsyncCircuitBreaker,
    BoundedExecutor,
    CircuitOpenError,
    retry_async,
)
from app.utils.system_metrics import rss_memory_bytes
from app.utils.usage_store import CallUsage, UsageStore

logger = logging.getLogger(__name__)
PCM16_16KHZ_BYTES_PER_SECOND = 32000


@dataclass
class CallSession:
    """In-memory session state for a live call."""

    call_id: str
    tenant_id: str
    campaign_id: str
    started_at_monotonic: float
    messages: list[dict[str, str]] = field(default_factory=list)
    input_tokens: int = 0
    output_tokens: int = 0
    stt_audio_seconds: float = 0.0
    tts_audio_seconds: float = 0.0

    @property
    def total_tokens(self) -> int:
        """Total estimated token usage for this call."""

        return self.input_tokens + self.output_tokens


class SessionManager:
    """Coordinates STT -> LLM -> TTS pipeline per call."""

    def __init__(
        self,
        *,
        telephony: VobizAdapter,
        stt: SarvamSTTAdapter,
        tts: CartesiaTTSAdapter,
        llm: GroqLlamaAdapter,
        max_concurrent_calls: int,
        max_concurrency_per_campaign: int,
        max_calls_per_minute_per_campaign: int,
        max_call_duration_seconds: int,
        max_tokens_per_call: int,
        max_cost_per_call_usd: float,
        cost_input_per_1k_tokens_usd: float,
        cost_output_per_1k_tokens_usd: float,
        cost_stt_per_minute_usd: float,
        cost_tts_per_minute_usd: float,
        cost_telephony_per_minute_usd: float,
        usage_store: UsageStore,
        circuit_failure_threshold: int,
        circuit_recovery_seconds: float,
    ) -> None:
        self._telephony = telephony
        self._stt = stt
        self._tts = tts
        self._llm = llm
        self._sessions: dict[str, CallSession] = {}
        self._executor = BoundedExecutor(max_concurrent_calls)

        self._max_concurrency_per_campaign = max_concurrency_per_campaign
        self._max_calls_per_minute_per_campaign = max_calls_per_minute_per_campaign
        self._max_call_duration_seconds = max_call_duration_seconds
        self._max_tokens_per_call = max_tokens_per_call
        self._max_cost_per_call_usd = max_cost_per_call_usd

        self._cost_input_per_1k_tokens_usd = cost_input_per_1k_tokens_usd
        self._cost_output_per_1k_tokens_usd = cost_output_per_1k_tokens_usd
        self._cost_stt_per_minute_usd = cost_stt_per_minute_usd
        self._cost_tts_per_minute_usd = cost_tts_per_minute_usd
        self._cost_telephony_per_minute_usd = cost_telephony_per_minute_usd
        self._usage_store = usage_store

        self._loop_lag_seconds = 0.0
        self._lag_task: asyncio.Task[None] | None = None

        self._completed_calls = 0
        self._dropped_calls = 0
        self._global_input_tokens = 0
        self._global_output_tokens = 0
        self._completed_call_total_tokens: deque[int] = deque(maxlen=5000)
        self._recent_token_events: deque[tuple[float, int, int]] = deque(maxlen=20000)
        self._tenant_active_calls: dict[str, int] = defaultdict(int)
        self._campaign_active_calls: dict[tuple[str, str], int] = defaultdict(int)
        self._campaign_starts: dict[tuple[str, str], deque[float]] = defaultdict(deque)

        self._stt_breaker = AsyncCircuitBreaker(
            failure_threshold=circuit_failure_threshold,
            recovery_timeout_seconds=circuit_recovery_seconds,
        )
        self._tts_breaker = AsyncCircuitBreaker(
            failure_threshold=circuit_failure_threshold,
            recovery_timeout_seconds=circuit_recovery_seconds,
        )
        self._llm_breaker = AsyncCircuitBreaker(
            failure_threshold=circuit_failure_threshold,
            recovery_timeout_seconds=circuit_recovery_seconds,
        )
        self._telephony_breaker = AsyncCircuitBreaker(
            failure_threshold=circuit_failure_threshold,
            recovery_timeout_seconds=circuit_recovery_seconds,
        )

    async def create_session(
        self, call_id: str, *, tenant_id: str = "default", campaign_id: str = "default"
    ) -> None:
        """Initialize a new live session."""

        if call_id not in self._sessions:
            key = (tenant_id, campaign_id)
            now = time.monotonic()
            starts = self._campaign_starts[key]
            while starts and (now - starts[0]) > 60:
                starts.popleft()
            if self._campaign_active_calls[key] >= self._max_concurrency_per_campaign:
                logger.warning(
                    "campaign_concurrency_limit_exceeded tenant_id=%s campaign_id=%s",
                    tenant_id,
                    campaign_id,
                )
                self._dropped_calls += 1
                try:
                    await self._telephony.end_call(call_id)
                except Exception:  # noqa: BLE001
                    logger.exception("limit_reject_hangup_failed call_id=%s", call_id)
                return
            if len(starts) >= self._max_calls_per_minute_per_campaign:
                logger.warning(
                    "campaign_rpm_limit_exceeded tenant_id=%s campaign_id=%s",
                    tenant_id,
                    campaign_id,
                )
                self._dropped_calls += 1
                try:
                    await self._telephony.end_call(call_id)
                except Exception:  # noqa: BLE001
                    logger.exception("limit_reject_hangup_failed call_id=%s", call_id)
                return
            starts.append(now)
            self._sessions[call_id] = CallSession(
                call_id=call_id,
                tenant_id=tenant_id,
                campaign_id=campaign_id,
                started_at_monotonic=time.monotonic(),
                messages=[
                    {
                        "role": "system",
                        "content": "You are a concise voice AI assistant orchestrated by Bolna.",
                    }
                ],
            )
            self._tenant_active_calls[tenant_id] += 1
            self._campaign_active_calls[key] += 1
            logger.info("session_created call_id=%s", call_id)

    async def end_session(self, call_id: str, *, dropped: bool = False) -> None:
        """Tear down and remove session state."""

        session = self._sessions.pop(call_id, None)
        if session is None:
            return

        if dropped:
            self._dropped_calls += 1
        else:
            self._completed_calls += 1

        self._tenant_active_calls[session.tenant_id] = max(
            0, self._tenant_active_calls[session.tenant_id] - 1
        )
        campaign_key = (session.tenant_id, session.campaign_id)
        self._campaign_active_calls[campaign_key] = max(
            0, self._campaign_active_calls[campaign_key] - 1
        )

        self._global_input_tokens += session.input_tokens
        self._global_output_tokens += session.output_tokens
        self._completed_call_total_tokens.append(session.total_tokens)
        self._recent_token_events.append((time.monotonic(), session.input_tokens, session.output_tokens))
        await self._usage_store.insert_call(
            CallUsage(
                call_id=session.call_id,
                tenant_id=session.tenant_id,
                campaign_id=session.campaign_id,
                duration_seconds=max(0.0, time.monotonic() - session.started_at_monotonic),
                input_tokens=session.input_tokens,
                output_tokens=session.output_tokens,
                estimated_cost_usd=self._estimated_call_cost_usd(session),
                dropped=dropped,
            )
        )

        logger.info(
            "session_ended call_id=%s tenant_id=%s campaign_id=%s dropped=%s input_tokens=%d output_tokens=%d est_cost_usd=%.5f",
            call_id,
            session.tenant_id,
            session.campaign_id,
            dropped,
            session.input_tokens,
            session.output_tokens,
            self._estimated_call_cost_usd(session),
        )

    async def process_audio_chunk(self, call_id: str, audio_pcm: bytes) -> None:
        """Process one inbound speech frame and stream response audio back."""

        await self._executor.run(lambda: self._process_audio_chunk(call_id, audio_pcm))

    async def _process_audio_chunk(self, call_id: str, audio_pcm: bytes) -> None:
        session = self._sessions.get(call_id)
        if session is None:
            logger.warning("missing_session call_id=%s", call_id)
            return

        if time.monotonic() - session.started_at_monotonic > self._max_call_duration_seconds:
            await self._terminate_with_message(call_id, "Maximum call duration reached. Goodbye.")
            return

        session.stt_audio_seconds += len(audio_pcm) / PCM16_16KHZ_BYTES_PER_SECOND

        try:
            user_text = await self._stt_breaker.call(
                lambda: retry_async(lambda: self._stt.transcribe(audio_pcm))
            )
        except CircuitOpenError:
            logger.warning("stt_circuit_open call_id=%s", call_id)
            return
        except Exception:
            logger.exception("stt_failed call_id=%s", call_id)
            return

        if not user_text:
            return

        user_tokens = self._estimate_tokens(user_text)
        session.input_tokens += user_tokens
        self._recent_token_events.append((time.monotonic(), user_tokens, 0))
        session.messages.append({"role": "user", "content": user_text})

        if await self._budget_exceeded(session):
            await self._terminate_with_message(call_id, "This call reached its usage budget. Goodbye.")
            return

        try:
            assistant_text = await self._llm_breaker.call(
                lambda: retry_async(lambda: self._llm.complete(session.messages))
            )
        except CircuitOpenError:
            logger.warning("llm_circuit_open call_id=%s", call_id)
            await self._drop_call_safely(call_id)
            return
        except Exception:
            logger.exception("llm_failed call_id=%s", call_id)
            await self._drop_call_safely(call_id)
            return

        output_tokens = self._estimate_tokens(assistant_text)
        session.output_tokens += output_tokens
        self._recent_token_events.append((time.monotonic(), 0, output_tokens))
        session.messages.append({"role": "assistant", "content": assistant_text})

        if await self._budget_exceeded(session):
            await self._terminate_with_message(call_id, "This call reached its usage budget. Goodbye.")
            return

        try:
            async for audio_out in self._tts_breaker.iterate(
                self._tts.synthesize_stream(assistant_text)
            ):
                session.tts_audio_seconds += len(audio_out) / PCM16_16KHZ_BYTES_PER_SECOND
                await self._telephony_breaker.call(
                    lambda: retry_async(lambda: self._telephony.send_audio(call_id, audio_out))
                )
        except CircuitOpenError:
            logger.warning("tts_or_telephony_circuit_open call_id=%s", call_id)
            await self._drop_call_safely(call_id)
        except Exception:
            logger.exception("tts_or_telephony_failed call_id=%s", call_id)
            await self._drop_call_safely(call_id)

    async def _budget_exceeded(self, session: CallSession) -> bool:
        """Check token and estimated cost budgets for a call."""

        if session.total_tokens >= self._max_tokens_per_call:
            return True
        return self._estimated_call_cost_usd(session) >= self._max_cost_per_call_usd

    async def _terminate_with_message(self, call_id: str, message: str) -> None:
        """Send one final message and then drop call safely."""

        try:
            async for audio_out in self._tts_breaker.iterate(self._tts.synthesize_stream(message)):
                await self._telephony_breaker.call(
                    lambda: retry_async(lambda: self._telephony.send_audio(call_id, audio_out))
                )
        except Exception:  # noqa: BLE001
            logger.exception("termination_message_failed call_id=%s", call_id)
        await self._drop_call_safely(call_id)

    async def _drop_call_safely(self, call_id: str) -> None:
        """Best-effort call teardown when provider chain is degraded."""

        try:
            await self._telephony.end_call(call_id)
        except Exception:  # noqa: BLE001
            logger.exception("call_drop_failed call_id=%s", call_id)
        await self.end_session(call_id, dropped=True)

    def _estimate_tokens(self, text: str) -> int:
        """Rough token estimate for per-call usage monitoring."""

        return max(1, len(text) // 4)

    def _estimated_call_cost_usd(self, session: CallSession) -> float:
        """Estimate call cost from token and audio usage."""

        token_in_cost = (session.input_tokens / 1000) * self._cost_input_per_1k_tokens_usd
        token_out_cost = (session.output_tokens / 1000) * self._cost_output_per_1k_tokens_usd
        stt_cost = (session.stt_audio_seconds / 60) * self._cost_stt_per_minute_usd
        tts_cost = (session.tts_audio_seconds / 60) * self._cost_tts_per_minute_usd
        telephony_seconds = max(0.0, time.monotonic() - session.started_at_monotonic)
        telephony_cost = (telephony_seconds / 60) * self._cost_telephony_per_minute_usd
        return token_in_cost + token_out_cost + stt_cost + tts_cost + telephony_cost

    def _prune_recent_events(self) -> None:
        """Keep rolling-window token metrics to the latest 60s."""

        cutoff = time.monotonic() - 60
        while self._recent_token_events and self._recent_token_events[0][0] < cutoff:
            self._recent_token_events.popleft()

    def _p95_completed_tokens(self) -> float:
        """Compute p95 tokens per completed call."""

        data = sorted(self._completed_call_total_tokens)
        if not data:
            return 0.0
        idx = max(0, math.ceil(0.95 * len(data)) - 1)
        return float(data[idx])

    def _avg_completed_tokens(self) -> float:
        """Compute mean tokens per completed call."""

        if not self._completed_call_total_tokens:
            return 0.0
        return float(sum(self._completed_call_total_tokens) / len(self._completed_call_total_tokens))

    def _llm_burn_rate_usd_per_min(self) -> float:
        """Estimate LLM burn from rolling one-minute token throughput."""

        self._prune_recent_events()
        in_tokens = sum(event[1] for event in self._recent_token_events)
        out_tokens = sum(event[2] for event in self._recent_token_events)
        return (in_tokens / 1000) * self._cost_input_per_1k_tokens_usd + (
            out_tokens / 1000
        ) * self._cost_output_per_1k_tokens_usd

    def _runtime_burn_rate_usd_per_min(self) -> float:
        """Estimate total runtime burn rate for active traffic."""

        active = len(self._sessions)
        live_media = active * (
            self._cost_stt_per_minute_usd
            + self._cost_tts_per_minute_usd
            + self._cost_telephony_per_minute_usd
        )
        return self._llm_burn_rate_usd_per_min() + live_media

    async def _sample_loop_lag_forever(self) -> None:
        """Track event-loop lag for metrics endpoint."""

        interval = 0.1
        while True:
            before = time.perf_counter()
            await asyncio.sleep(interval)
            after = time.perf_counter()
            self._loop_lag_seconds = max(0.0, after - before - interval)

    async def start_background_tasks(self) -> None:
        """Start manager-owned background tasks."""

        if self._lag_task is None or self._lag_task.done():
            self._lag_task = asyncio.create_task(self._sample_loop_lag_forever())

    async def stop_background_tasks(self) -> None:
        """Stop manager-owned background tasks."""

        if self._lag_task is not None:
            self._lag_task.cancel()
            try:
                await self._lag_task
            except asyncio.CancelledError:
                pass
            self._lag_task = None

    def metrics_snapshot(self) -> dict[str, Any]:
        """Expose runtime metrics for health and Prometheus output."""

        self._prune_recent_events()
        rolling_input = sum(event[1] for event in self._recent_token_events)
        rolling_output = sum(event[2] for event in self._recent_token_events)

        return {
            "active_sessions": len(self._sessions),
            "active_tenants": sum(1 for v in self._tenant_active_calls.values() if v > 0),
            "active_campaigns": sum(1 for v in self._campaign_active_calls.values() if v > 0),
            "completed_calls": self._completed_calls,
            "dropped_calls": self._dropped_calls,
            "memory_rss_bytes": rss_memory_bytes(),
            "event_loop_lag_seconds": self._loop_lag_seconds,
            "stt_circuit_state": self._stt_breaker.state,
            "tts_circuit_state": self._tts_breaker.state,
            "llm_circuit_state": self._llm_breaker.state,
            "telephony_circuit_state": self._telephony_breaker.state,
            "llm_tokens_input_total": self._global_input_tokens,
            "llm_tokens_output_total": self._global_output_tokens,
            "llm_tokens_total_global": self._global_input_tokens + self._global_output_tokens,
            "llm_tokens_total_rolling_1m": rolling_input + rolling_output,
            "avg_tokens_per_call": self._avg_completed_tokens(),
            "p95_tokens_per_call": self._p95_completed_tokens(),
            "llm_burn_rate_usd_per_min": self._llm_burn_rate_usd_per_min(),
            "runtime_burn_rate_usd_per_min": self._runtime_burn_rate_usd_per_min(),
        }

    async def run_forever(self) -> None:
        """Main loop that dispatches events from telephony provider."""

        from app.orchestration.call_handlers import CallHandlers

        handlers = CallHandlers(self)
        async for event in self._telephony.iter_events():
            await handlers.handle(event)

    async def tenant_usage_summary(self, tenant_id: str, minutes: int = 60) -> dict[str, float]:
        """Return persisted usage summary for a tenant."""

        summary = await self._usage_store.tenant_summary(tenant_id, minutes=minutes)
        summary["active_calls"] = float(self._tenant_active_calls.get(tenant_id, 0))
        return summary

    def peek_call_snapshot(self, call_id: str) -> dict[str, Any] | None:
        """Return current in-memory call snapshot without mutating state."""

        session = self._sessions.get(call_id)
        if session is None:
            return None
        transcript_lines: list[str] = []
        for msg in session.messages:
            role = msg.get("role", "")
            if role == "system":
                continue
            speaker = "Agent" if role == "assistant" else "User"
            transcript_lines.append(f"{speaker}: {msg.get('content', '')}")
        return {
            "call_id": session.call_id,
            "tenant_id": session.tenant_id,
            "campaign_id": session.campaign_id,
            "duration": int(max(0.0, time.monotonic() - session.started_at_monotonic)),
            "transcript": "\\n".join(transcript_lines),
            "cost": round(self._estimated_call_cost_usd(session), 5),
        }
