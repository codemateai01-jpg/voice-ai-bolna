"""Pydantic request/response models for v1 API."""

from __future__ import annotations

from pydantic import BaseModel, Field


class LLMConfig(BaseModel):
    provider: str
    model: str
    max_tokens: int
    temperature: float


class TTSConfig(BaseModel):
    provider: str
    model: str
    voice: str
    voice_id: str


class STTConfig(BaseModel):
    provider: str
    model: str
    language: str


class CallConfig(BaseModel):
    hangup_after_silence: int
    max_duration: int
    interruption_words: int
    backchanneling: bool
    voicemail_detection: bool


class AgentUpsertRequest(BaseModel):
    agent_id: str
    tenant_id: str
    name: str
    system_prompt: str
    welcome_message: str
    llm: LLMConfig
    tts: TTSConfig
    stt: STTConfig
    call_config: CallConfig


class CreateCallRequest(BaseModel):
    agent_id: str
    tenant_id: str
    phone_number: str
    from_number: str
    campaign_id: str | None = None


class SimpleAgentResponse(BaseModel):
    success: bool = True
    agent_id: str
    status: str


class SimpleCallResponse(BaseModel):
    success: bool = True
    call_id: str
    status: str


class DeleteResponse(BaseModel):
    success: bool = True


class CallDetailsResponse(BaseModel):
    call_id: str
    agent_id: str
    status: str
    duration: int
    transcript: str
    recording_url: str | None = None
    sentiment: str | None = None
    cost: float
    created_at: str
