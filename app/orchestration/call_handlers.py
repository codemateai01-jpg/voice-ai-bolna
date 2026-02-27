"""Call event handlers decoupled from transport/web framework."""

from __future__ import annotations

from app.orchestration.session_manager import SessionManager
from app.providers.vobiz_adapter import CallEvent


class CallHandlers:
    """Dispatches normalized call events to session manager actions."""

    def __init__(self, manager: SessionManager) -> None:
        self._manager = manager

    async def handle(self, event: CallEvent) -> None:
        """Handle one event based on type."""

        if event.event_type == "call.started":
            await self._manager.create_session(
                event.call_id, tenant_id=event.tenant_id, campaign_id=event.campaign_id
            )
            return
        if event.event_type == "call.ended":
            await self._manager.end_session(event.call_id)
            return
        if event.event_type == "media.audio":
            audio = event.payload.get("audio", b"")
            if isinstance(audio, str):
                audio = audio.encode("utf-8")
            await self._manager.process_audio_chunk(event.call_id, audio)
