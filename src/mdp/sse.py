"""Live channels as server-sent events: the WebSocket's frames over plain HTTP."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import StreamingResponse

from mdp.access import Access
from mdp.hub import CandleHub, ClientTooSlowError
from mdp.subscriptions import RefusedError, Subscription, parse_subscription

HEARTBEAT_S = 15.0

router = APIRouter()


async def events(hub: CandleHub, wanted: Subscription, limit: int = 0) -> AsyncIterator[str]:
    """Joins the hub on the first read, so a client gone before that leaves nothing behind."""
    if limit and hub.clients >= limit:
        return  # filled since the handler looked; the reconnect is answered 503
    client = hub.connect()
    try:
        yield ": connected\n\n"
        for channel in wanted.channels:
            await hub.subscribe(client, channel, wanted.delivery)
            if not wanted.delivery.closed_only:
                await hub.send_snapshot(client, channel)
        while True:
            try:
                frame = await asyncio.wait_for(client.next_frame(), HEARTBEAT_S)
            except TimeoutError:
                yield ": keep-alive\n\n"  # so that proxies keep the connection open
            else:
                yield f"data: {frame}\n\n"
    except ClientTooSlowError:
        return  # EventSource reconnects by itself, and is sent the current candle
    finally:
        await hub.leave(client)


@router.get("/v1/stream", response_class=StreamingResponse)
async def stream(
    request: Request,
    channel: Annotated[list[str], Query(min_length=1, max_length=50)],
    *,
    closed_only: bool = False,
    throttle_ms: int = 0,
) -> StreamingResponse:
    """Channels as server-sent events; repeat ``channel``, e.g. ``candles:BTC-USDT:1m``.

    Each event is a WebSocket frame, starting with the current candle.
    """
    state = request.app.state
    access: Access = state.access
    options = {"closed_only": closed_only, "throttle_ms": throttle_ms}
    try:
        wanted = parse_subscription(options, channel, state.symbols)
    except RefusedError as exc:
        raise HTTPException(422, str(exc)) from None
    if len(wanted.channels) > state.ws_max_channels:
        raise HTTPException(422, "too many channels")
    if access.ws_max_clients and state.hub.clients >= access.ws_max_clients:
        raise HTTPException(503, "too many live clients", headers={"Retry-After": "10"})
    return StreamingResponse(
        events(state.hub, wanted, access.ws_max_clients),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
