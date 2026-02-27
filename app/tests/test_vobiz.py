"""Unit tests for Vobiz telephony adapter."""

from __future__ import annotations

import pytest
import httpx

from app.providers.vobiz_adapter import CallEvent, VobizAdapter


@pytest.mark.asyncio
async def test_start_call_returns_id() -> None:
    """Adapter returns provider call id on success."""

    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/calls"
        return httpx.Response(200, json={"call_id": "call-123"})

    transport = httpx.MockTransport(handler)
    client = httpx.AsyncClient(transport=transport)
    adapter = VobizAdapter(
        base_url="https://vobiz.test",
        api_key="k",
        sip_domain="sip.vobiz.test",
        timeout_seconds=3,
        client=client,
    )

    call_id = await adapter.start_call("+10000000001", "+10000000002")
    assert call_id == "call-123"
    await adapter.aclose()


@pytest.mark.asyncio
async def test_iter_events_yields_pushed_event() -> None:
    """Events pushed into queue can be consumed by iterator."""

    adapter = VobizAdapter(
        base_url="https://vobiz.test",
        api_key="k",
        sip_domain="sip.vobiz.test",
        timeout_seconds=3,
        client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200))),
    )

    expected = CallEvent(call_id="c1", event_type="call.started", payload={})
    await adapter.push_event(expected)

    stream = adapter.iter_events()
    actual = await stream.__anext__()
    assert actual == expected
    await adapter.aclose()
