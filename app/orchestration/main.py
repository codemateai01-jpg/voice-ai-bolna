"""Application entrypoint for Bolna-style voice call orchestration."""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Request, status
from fastapi.responses import PlainTextResponse

from app.api.v1_models import (
    AgentUpsertRequest,
    CallDetailsResponse,
    CreateCallRequest,
    DeleteResponse,
    SimpleAgentResponse,
    SimpleCallResponse,
)
from app.orchestration.router import EventRouter
from app.orchestration.session_manager import SessionManager
from app.providers.cartesia_tts import CartesiaTTSAdapter
from app.providers.groq_llama import GroqLlamaAdapter
from app.providers.sarvam_stt import SarvamSTTAdapter
from app.providers.vobiz_adapter import VobizAdapter
from app.utils.config import load_settings
from app.utils.control_store import ControlStore
from app.utils.outbound_webhook import OutboundWebhookDispatcher
from app.utils.security import (
    EventDeduplicator,
    WebhookValidationConfig,
    WebhookValidationError,
    WebhookValidator,
)
from app.utils.usage_store import UsageStore

settings = load_settings()
logging.basicConfig(
    level=getattr(logging, settings.log_level.upper(), logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger(__name__)

telephony = VobizAdapter(
    base_url=settings.vobiz_base_url,
    api_key=settings.vobiz_api_key,
    sip_domain=settings.vobiz_sip_domain,
    timeout_seconds=settings.request_timeout_seconds,
)
stt = SarvamSTTAdapter(
    base_url=settings.sarvam_base_url,
    api_key=settings.sarvam_api_key,
    language_code=settings.sarvam_language_code,
    timeout_seconds=settings.request_timeout_seconds,
)
tts = CartesiaTTSAdapter(
    base_url=settings.cartesia_base_url,
    api_key=settings.cartesia_api_key,
    voice_id=settings.cartesia_voice_id,
    timeout_seconds=settings.request_timeout_seconds,
)
llm = GroqLlamaAdapter(
    base_url=settings.groq_base_url,
    api_key=settings.groq_api_key,
    model=settings.groq_model,
    timeout_seconds=settings.request_timeout_seconds,
)
usage_store = UsageStore(settings.usage_db_path)
control_store = ControlStore(settings.control_db_path)
webhook_dispatcher = OutboundWebhookDispatcher(
    url=settings.outbound_webhook_url,
    secret=settings.outbound_webhook_secret,
    timeout_seconds=settings.request_timeout_seconds,
)
manager = SessionManager(
    telephony=telephony,
    stt=stt,
    tts=tts,
    llm=llm,
    max_concurrent_calls=settings.max_concurrent_calls,
    max_concurrency_per_campaign=settings.max_concurrency_per_campaign,
    max_calls_per_minute_per_campaign=settings.max_calls_per_minute_per_campaign,
    max_call_duration_seconds=settings.max_call_duration_seconds,
    max_tokens_per_call=settings.max_tokens_per_call,
    max_cost_per_call_usd=settings.max_cost_per_call_usd,
    cost_input_per_1k_tokens_usd=settings.cost_input_per_1k_tokens_usd,
    cost_output_per_1k_tokens_usd=settings.cost_output_per_1k_tokens_usd,
    cost_stt_per_minute_usd=settings.cost_stt_per_minute_usd,
    cost_tts_per_minute_usd=settings.cost_tts_per_minute_usd,
    cost_telephony_per_minute_usd=settings.cost_telephony_per_minute_usd,
    usage_store=usage_store,
    circuit_failure_threshold=settings.circuit_failure_threshold,
    circuit_recovery_seconds=settings.circuit_recovery_seconds,
)
router = EventRouter(telephony=telephony)
webhook_validator = WebhookValidator(
    WebhookValidationConfig(
        secret=settings.webhook_secret,
        replay_window_seconds=settings.webhook_replay_window_seconds,
    )
)
event_deduplicator = EventDeduplicator(ttl_seconds=settings.webhook_replay_window_seconds)

app = FastAPI(title=settings.app_name)


def _require_admin_auth(x_admin_api_key: str | None = Header(default=None)) -> None:
    """Protect admin endpoints with static API key."""

    if x_admin_api_key != settings.admin_api_key:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="unauthorized")


def _require_bearer_auth(authorization: str | None = Header(default=None)) -> None:
    """Protect v1 endpoints with Bearer token."""

    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="unauthorized")
    token = authorization[len("Bearer ") :].strip()
    if token != settings.api_bearer_token:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="unauthorized")


async def _emit_outbound_event(event_name: str, call_record: dict[str, Any]) -> None:
    """Dispatch outbound webhook event payload in requested integration format."""

    payload = {
        "event": event_name,
        "call_id": call_record.get("call_id"),
        "agent_id": call_record.get("agent_id"),
        "tenant_id": call_record.get("tenant_id"),
        "phone_number": call_record.get("phone_number"),
        "duration": call_record.get("duration", 0),
        "transcript": call_record.get("transcript", ""),
        "recording_url": call_record.get("recording_url"),
        "sentiment": call_record.get("sentiment"),
        "cost": call_record.get("cost", 0),
        "campaign_id": call_record.get("campaign_id"),
    }
    await webhook_dispatcher.send(payload)


async def _sync_call_event(event: dict[str, Any]) -> None:
    """Update call state store and emit outbound webhook notifications."""

    call_id = str(event.get("call_id", ""))
    event_type = str(event.get("event_type", ""))
    if not call_id:
        return

    mapped = {
        "call.started": "started",
        "call.ringing": "ringing",
        "call.answered": "answered",
        "call.ended": "completed",
        "call.failed": "failed",
    }
    status_value = mapped.get(event_type)
    if not status_value:
        return

    snapshot = manager.peek_call_snapshot(call_id)
    if snapshot is not None:
        await control_store.update_call(
            call_id,
            duration=int(snapshot["duration"]),
            transcript=str(snapshot["transcript"]),
            cost=float(snapshot["cost"]),
        )

    await control_store.update_call(call_id, status=status_value)
    call_record = await control_store.get_call(call_id)
    if call_record is None:
        logger.warning("call_record_missing_for_event call_id=%s", call_id)
        return
    await _emit_outbound_event(f"call.{status_value}", call_record)


@app.on_event("startup")
async def startup() -> None:
    """Start the orchestration loop."""

    import asyncio

    await manager.start_background_tasks()
    asyncio.create_task(manager.run_forever())


@app.on_event("shutdown")
async def shutdown() -> None:
    """Close provider clients on process shutdown."""

    await manager.stop_background_tasks()
    await telephony.aclose()
    await stt.aclose()
    await tts.aclose()
    await llm.aclose()
    await webhook_dispatcher.aclose()


@app.get("/health")
async def health() -> dict[str, object]:
    """Liveness and core runtime probes."""

    snapshot = manager.metrics_snapshot()
    return {
        "status": "ok",
        "active_sessions": snapshot["active_sessions"],
        "event_loop_lag_seconds": snapshot["event_loop_lag_seconds"],
    }


@app.get("/runtime")
async def runtime_dashboard(_: None = Depends(_require_admin_auth)) -> dict[str, object]:
    """Runtime dashboard view for operators."""

    return manager.metrics_snapshot()


@app.get("/runtime/tenants/{tenant_id}")
async def tenant_usage(
    tenant_id: str,
    minutes: int = 60,
    _: None = Depends(_require_admin_auth),
) -> dict[str, float]:
    """Tenant usage and cost summary for dashboarding."""

    return await manager.tenant_usage_summary(tenant_id, minutes=minutes)


@app.get("/metrics", response_class=PlainTextResponse)
async def metrics(_: None = Depends(_require_admin_auth)) -> str:
    """Prometheus metrics endpoint."""

    snapshot = manager.metrics_snapshot()
    circuit_map = {"closed": 0, "half-open": 1, "open": 2}
    lines = [
        "# HELP voice_active_sessions Current number of active call sessions.",
        "# TYPE voice_active_sessions gauge",
        f"voice_active_sessions {snapshot['active_sessions']}",
        "# HELP voice_memory_rss_bytes Resident memory usage in bytes.",
        "# TYPE voice_memory_rss_bytes gauge",
        f"voice_memory_rss_bytes {snapshot['memory_rss_bytes']}",
        "# HELP voice_event_loop_lag_seconds Current event loop lag in seconds.",
        "# TYPE voice_event_loop_lag_seconds gauge",
        f"voice_event_loop_lag_seconds {snapshot['event_loop_lag_seconds']}",
        "# HELP voice_calls_active Current active calls.",
        "# TYPE voice_calls_active gauge",
        f"voice_calls_active {snapshot['active_sessions']}",
        "# HELP voice_tenants_active Current active tenants.",
        "# TYPE voice_tenants_active gauge",
        f"voice_tenants_active {snapshot['active_tenants']}",
        "# HELP voice_campaigns_active Current active campaigns.",
        "# TYPE voice_campaigns_active gauge",
        f"voice_campaigns_active {snapshot['active_campaigns']}",
        "# HELP voice_calls_completed Completed calls.",
        "# TYPE voice_calls_completed counter",
        f"voice_calls_completed {snapshot['completed_calls']}",
        "# HELP voice_calls_dropped Dropped calls.",
        "# TYPE voice_calls_dropped counter",
        f"voice_calls_dropped {snapshot['dropped_calls']}",
        "# HELP voice_ai_llm_tokens_total_global Aggregate input+output tokens.",
        "# TYPE voice_ai_llm_tokens_total_global counter",
        f"voice_ai_llm_tokens_total_global {snapshot['llm_tokens_total_global']}",
        "# HELP voice_ai_llm_tokens_rolling_1m Rolling 1-minute token throughput.",
        "# TYPE voice_ai_llm_tokens_rolling_1m gauge",
        f"voice_ai_llm_tokens_rolling_1m {snapshot['llm_tokens_total_rolling_1m']}",
        "# HELP voice_ai_avg_tokens_per_call Average tokens per completed call.",
        "# TYPE voice_ai_avg_tokens_per_call gauge",
        f"voice_ai_avg_tokens_per_call {snapshot['avg_tokens_per_call']}",
        "# HELP voice_ai_p95_tokens_per_call p95 tokens per completed call.",
        "# TYPE voice_ai_p95_tokens_per_call gauge",
        f"voice_ai_p95_tokens_per_call {snapshot['p95_tokens_per_call']}",
        "# HELP voice_ai_burn_rate_usd_per_min Estimated runtime burn rate.",
        "# TYPE voice_ai_burn_rate_usd_per_min gauge",
        f"voice_ai_burn_rate_usd_per_min {snapshot['runtime_burn_rate_usd_per_min']}",
        "# HELP voice_provider_circuit_state Circuit state by provider (0=closed,1=half-open,2=open).",
        "# TYPE voice_provider_circuit_state gauge",
        f"voice_provider_circuit_state{{provider=\"stt\"}} {circuit_map[str(snapshot['stt_circuit_state'])]}",
        f"voice_provider_circuit_state{{provider=\"tts\"}} {circuit_map[str(snapshot['tts_circuit_state'])]}",
        f"voice_provider_circuit_state{{provider=\"llm\"}} {circuit_map[str(snapshot['llm_circuit_state'])]}",
        f"voice_provider_circuit_state{{provider=\"telephony\"}} {circuit_map[str(snapshot['telephony_circuit_state'])]}",
    ]
    return "\n".join(lines) + "\n"


@app.post("/v1/agents", response_model=SimpleAgentResponse, status_code=status.HTTP_201_CREATED)
async def create_agent(
    request: AgentUpsertRequest,
    _: None = Depends(_require_bearer_auth),
) -> SimpleAgentResponse:
    """Create agent config."""

    payload = request.model_dump()
    await control_store.upsert_agent(payload, status="ready")
    return SimpleAgentResponse(agent_id=request.agent_id, status="ready")


@app.put("/v1/agents/{agent_id}", response_model=SimpleAgentResponse)
async def update_agent(
    agent_id: str,
    request: AgentUpsertRequest,
    _: None = Depends(_require_bearer_auth),
) -> SimpleAgentResponse:
    """Update agent config with full payload."""

    payload = request.model_dump()
    payload["agent_id"] = agent_id
    await control_store.upsert_agent(payload, status="updated")
    return SimpleAgentResponse(agent_id=agent_id, status="updated")


@app.get("/v1/agents/{agent_id}")
async def get_agent(agent_id: str, _: None = Depends(_require_bearer_auth)) -> dict[str, Any]:
    """Fetch full agent config."""

    record = await control_store.get_agent(agent_id)
    if record is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="agent not found")
    return record


@app.delete("/v1/agents/{agent_id}", response_model=DeleteResponse)
async def delete_agent(agent_id: str, _: None = Depends(_require_bearer_auth)) -> DeleteResponse:
    """Delete agent config."""

    existed = await control_store.delete_agent(agent_id)
    if not existed:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="agent not found")
    return DeleteResponse()


@app.post("/v1/calls", response_model=SimpleCallResponse, status_code=status.HTTP_201_CREATED)
async def create_call(
    request: CreateCallRequest,
    _: None = Depends(_require_bearer_auth),
) -> SimpleCallResponse:
    """Initiate outbound call for an agent."""

    agent = await control_store.get_agent(request.agent_id)
    if agent is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="agent not found")

    call_id = await telephony.start_call(request.phone_number, request.from_number)
    payload = request.model_dump()
    await control_store.create_call(payload, call_id)

    call_record = await control_store.get_call(call_id)
    if call_record is not None:
        await _emit_outbound_event("call.started", call_record)

    return SimpleCallResponse(call_id=call_id, status="initiated")


@app.get("/v1/calls/{call_id}", response_model=CallDetailsResponse)
async def get_call(
    call_id: str,
    _: None = Depends(_require_bearer_auth),
) -> CallDetailsResponse:
    """Fetch call status and history details."""

    record = await control_store.get_call(call_id)
    if record is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="call not found")
    return CallDetailsResponse(
        call_id=record["call_id"],
        agent_id=record["agent_id"],
        status=record["status"],
        duration=record["duration"],
        transcript=record["transcript"],
        recording_url=record.get("recording_url"),
        sentiment=record.get("sentiment"),
        cost=record["cost"],
        created_at=record["created_at"],
    )


@app.post("/webhooks/vobiz")
async def vobiz_webhook(
    request: Request,
    x_vobiz_signature: str | None = Header(default=None),
    x_vobiz_timestamp: str | None = Header(default=None),
    x_vobiz_event_id: str | None = Header(default=None),
) -> dict[str, str]:
    """Receive Vobiz call events and route into orchestrator."""

    body = await request.body()
    if settings.webhook_require_signature:
        try:
            webhook_validator.validate(
                timestamp=x_vobiz_timestamp or "",
                signature=x_vobiz_signature or "",
                body=body,
            )
        except WebhookValidationError as exc:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail=f"invalid webhook signature: {exc}",
            ) from exc

    try:
        event = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="invalid json body",
        ) from exc

    event_id = x_vobiz_event_id or str(event.get("event_id", ""))
    if not event_id:
        event_id = hashlib.sha256(body).hexdigest()
    if await event_deduplicator.check_and_mark(event_id):
        return {"status": "duplicate_ignored"}

    await _sync_call_event(event)
    await router.route(event)
    return {"status": "accepted"}
