"""Environment-driven configuration for the voice orchestration service."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    """All runtime settings are sourced from environment variables."""

    app_name: str
    log_level: str
    max_concurrent_calls: int
    max_concurrency_per_campaign: int
    max_calls_per_minute_per_campaign: int
    max_call_duration_seconds: int
    max_tokens_per_call: int
    max_cost_per_call_usd: float
    request_timeout_seconds: float

    api_bearer_token: str
    admin_api_key: str
    webhook_secret: str
    webhook_require_signature: bool
    webhook_replay_window_seconds: int
    outbound_webhook_url: str
    outbound_webhook_secret: str

    circuit_failure_threshold: int
    circuit_recovery_seconds: float

    vobiz_base_url: str
    vobiz_api_key: str
    vobiz_sip_domain: str

    sarvam_base_url: str
    sarvam_api_key: str
    sarvam_language_code: str

    cartesia_base_url: str
    cartesia_api_key: str
    cartesia_voice_id: str

    groq_base_url: str
    groq_api_key: str
    groq_model: str
    cost_input_per_1k_tokens_usd: float
    cost_output_per_1k_tokens_usd: float
    cost_stt_per_minute_usd: float
    cost_tts_per_minute_usd: float
    cost_telephony_per_minute_usd: float
    usage_db_path: str
    control_db_path: str


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def _bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def load_settings() -> Settings:
    """Load immutable settings from environment variables."""

    webhook_require_signature = _bool("WEBHOOK_REQUIRE_SIGNATURE", True)
    webhook_secret = os.getenv("WEBHOOK_SECRET", "")
    if webhook_require_signature and not webhook_secret:
        raise ValueError("WEBHOOK_SECRET is required when WEBHOOK_REQUIRE_SIGNATURE is enabled")

    return Settings(
        app_name=os.getenv("APP_NAME", "bolna-voice-orchestrator"),
        log_level=os.getenv("LOG_LEVEL", "INFO"),
        max_concurrent_calls=int(os.getenv("MAX_CONCURRENT_CALLS", "200")),
        max_concurrency_per_campaign=int(os.getenv("MAX_CONCURRENCY_PER_CAMPAIGN", "50")),
        max_calls_per_minute_per_campaign=int(
            os.getenv("MAX_CALLS_PER_MINUTE_PER_CAMPAIGN", "120")
        ),
        max_call_duration_seconds=int(os.getenv("MAX_CALL_DURATION_SECONDS", "900")),
        max_tokens_per_call=int(os.getenv("MAX_TOKENS_PER_CALL", "4000")),
        max_cost_per_call_usd=float(os.getenv("MAX_COST_PER_CALL_USD", "0.15")),
        request_timeout_seconds=float(os.getenv("REQUEST_TIMEOUT_SECONDS", "15")),
        api_bearer_token=_required("API_BEARER_TOKEN"),
        admin_api_key=_required("ADMIN_API_KEY"),
        webhook_secret=webhook_secret,
        webhook_require_signature=webhook_require_signature,
        webhook_replay_window_seconds=int(
            os.getenv("WEBHOOK_REPLAY_WINDOW_SECONDS", "300")
        ),
        outbound_webhook_url=os.getenv("OUTBOUND_WEBHOOK_URL", ""),
        outbound_webhook_secret=os.getenv("OUTBOUND_WEBHOOK_SECRET", ""),
        circuit_failure_threshold=int(os.getenv("CIRCUIT_FAILURE_THRESHOLD", "5")),
        circuit_recovery_seconds=float(os.getenv("CIRCUIT_RECOVERY_SECONDS", "10")),
        vobiz_base_url=_required("VOBIZ_BASE_URL"),
        vobiz_api_key=_required("VOBIZ_API_KEY"),
        vobiz_sip_domain=_required("VOBIZ_SIP_DOMAIN"),
        sarvam_base_url=_required("SARVAM_BASE_URL"),
        sarvam_api_key=_required("SARVAM_API_KEY"),
        sarvam_language_code=os.getenv("SARVAM_LANGUAGE_CODE", "en-IN"),
        cartesia_base_url=_required("CARTESIA_BASE_URL"),
        cartesia_api_key=_required("CARTESIA_API_KEY"),
        cartesia_voice_id=_required("CARTESIA_VOICE_ID"),
        groq_base_url=os.getenv("GROQ_BASE_URL", "https://api.groq.com/openai/v1"),
        groq_api_key=_required("GROQ_API_KEY"),
        groq_model=os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile"),
        cost_input_per_1k_tokens_usd=float(
            os.getenv("COST_INPUT_PER_1K_TOKENS_USD", "0.00059")
        ),
        cost_output_per_1k_tokens_usd=float(
            os.getenv("COST_OUTPUT_PER_1K_TOKENS_USD", "0.00079")
        ),
        cost_stt_per_minute_usd=float(os.getenv("COST_STT_PER_MINUTE_USD", "0.01")),
        cost_tts_per_minute_usd=float(os.getenv("COST_TTS_PER_MINUTE_USD", "0.03")),
        cost_telephony_per_minute_usd=float(
            os.getenv("COST_TELEPHONY_PER_MINUTE_USD", "0.02")
        ),
        usage_db_path=os.getenv("USAGE_DB_PATH", "data/usage.db"),
        control_db_path=os.getenv("CONTROL_DB_PATH", "data/control.db"),
    )
