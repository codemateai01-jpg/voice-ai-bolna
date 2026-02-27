"""Route webhook-style call events into the session manager."""

from __future__ import annotations

from typing import Any

from app.providers.vobiz_adapter import CallEvent, VobizAdapter


class EventRouter:
    """Maps transport events into a normalized internal model."""

    def __init__(self, telephony: VobizAdapter) -> None:
        self._telephony = telephony

    async def route(self, body: dict[str, Any]) -> None:
        """Parse inbound payload and forward to telephony event stream."""

        call_id = str(body.get("call_id", ""))
        event_type = str(body.get("event_type", ""))
        payload = dict(body.get("payload", {}))
        tenant_id = str(body.get("tenant_id") or payload.get("tenant_id") or "default")
        campaign_id = str(
            body.get("campaign_id") or payload.get("campaign_id") or "default"
        )
        if not call_id or not event_type:
            return
        await self._telephony.push_event(
            CallEvent(
                call_id=call_id,
                event_type=event_type,
                payload=payload,
                tenant_id=tenant_id,
                campaign_id=campaign_id,
            )
        )
