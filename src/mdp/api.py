"""The HTTP face of the pipeline: candle history over REST, live candles over WebSocket.

REST ``GET /v1/candles`` reads TimescaleDB; the WebSocket at ``/v1/ws`` relays
the aggregator's snapshots through the ``CandleHub``. A client loads history
first, then subscribes: it is sent the current candle, and whatever changes after
that arrives as the next snapshot, so there is no gap to stitch.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Annotated, Any, Literal

import redis.asyncio as aioredis
from fastapi import (
    APIRouter,
    Depends,
    FastAPI,
    HTTPException,
    Query,
    Request,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse, Response
from prometheus_client import make_asgi_app
from pydantic import BaseModel

from mdp import __version__, analytics, market, sse, udf
from mdp.access import API_KEY_HEADER, Access, authorize
from mdp.fill import fill_flat
from mdp.http_metrics import HttpMetrics
from mdp.hub import CHANNEL_PATTERN, CandleHub, Client, ClientTooSlowError
from mdp.params import (
    EARLIEST_MS,
    LATEST_MS,
    Backend,
    ConditionalRoute,
    known_symbol,
    now_ms,
    parse_time,
)
from mdp.schema import Candle
from mdp.subscriptions import RefusedError, Subscription, expand_all, parse_subscription
from mdp.timeframes import Timeframe

__all__ = ["Backend", "create_app", "parse_time"]

log = logging.getLogger(__name__)

MAX_LIMIT = 5_000
MAX_CHANNELS_PER_CLIENT = 50
AUTH_TIMEOUT_S = 10.0
_UNAUTHORIZED = {"op": "error", "error": "unauthorized"}


type Resources = Callable[[], AbstractAsyncContextManager[tuple[Backend, aioredis.Redis]]]


class CandlesResponse(BaseModel):
    symbol: str
    tf: Timeframe
    candles: list[Candle]
    next_cursor: int | None = None  # pass as `cursor` for the next page


class FilledCandlesResponse(CandlesResponse):
    filled: list[int]  # the `time` of every candle that was made up


class SymbolsResponse(BaseModel):
    symbols: list[str]
    timeframes: list[Timeframe]


_CSV_COLUMNS = (
    "time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_volume",
    "buy_volume",
    "sell_volume",
    "vwap",
    "trades",
    "closed",
)
NEXT_CURSOR_HEADER = "X-Next-Cursor"


def _csv(rows: Sequence[Candle], filled: list[int] | None, next_cursor: int | None) -> Response:
    """Numbers and booleans only, so nothing here needs quoting or escaping."""
    made_up = None if filled is None else set(filled)
    header = [*_CSV_COLUMNS, *([] if made_up is None else ["filled"])]
    lines = [",".join(header)]
    for candle in rows:
        data = candle.model_dump(mode="json")
        values = [data[name] for name in _CSV_COLUMNS]
        if made_up is not None:
            values.append(candle.time in made_up)
        lines.append(
            ",".join(
                "" if v is None else str(v).lower() if isinstance(v, bool) else str(v)
                for v in values
            )
        )
    body = "\r\n".join(lines) + "\r\n"
    return Response(body, media_type="text/csv", headers=_cursor_header(next_cursor))


def _ndjson(rows: Sequence[Candle], filled: list[int] | None, next_cursor: int | None) -> Response:
    if filled is None:
        lines = [candle.model_dump_json() for candle in rows]
    else:
        made_up = set(filled)
        lines = [
            json.dumps(c.model_dump(mode="json") | {"filled": c.time in made_up}) for c in rows
        ]
    body = "".join(f"{line}\n" for line in lines)
    return Response(body, media_type="application/x-ndjson", headers=_cursor_header(next_cursor))


def _cursor_header(next_cursor: int | None) -> dict[str, str]:
    return {} if next_cursor is None else {NEXT_CURSOR_HEADER: str(next_cursor)}


router = APIRouter(route_class=ConditionalRoute)  # data: behind the API key, when one is set
public = APIRouter()  # probes, and the WebSocket, which checks the key itself


def create_app(
    resources: Resources,
    symbols: Sequence[str],
    *,
    api_key: str = "",
    api_keys: Mapping[str, str] | None = None,
    cors_origins: Sequence[str] = (),
    rate_limit: int = 0,
    gzip: bool = False,
    ws_origins: Sequence[str] = (),
    ws_max_clients: int = 0,
    ws_max_channels: int = MAX_CHANNELS_PER_CLIENT,
    ws_queue_size: int = 256,
) -> FastAPI:
    """``api_keys`` are more keys beside ``api_key``, by the name their use is counted under."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        async with resources() as (store, redis):
            hub = CandleHub(redis, latest=store.latest_candle, client_queue_size=ws_queue_size)
            await hub.start()
            app.state.store, app.state.redis, app.state.hub = store, redis, hub
            try:
                yield
            finally:
                await hub.stop()

    app = FastAPI(title="Market Data Pipeline", version=__version__, lifespan=lifespan)
    app.state.symbols = frozenset(symbols)
    app.state.access = Access(
        keys={**({"default": api_key} if api_key else {}), **(api_keys or {})},
        rate_limit=rate_limit,
        ws_origins=frozenset(ws_origins),
        ws_max_clients=ws_max_clients,
    )
    app.state.ws_max_channels = ws_max_channels
    if gzip:
        app.add_middleware(GZipMiddleware, minimum_size=1_000)
    if cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(cors_origins),
            allow_methods=["GET"],
            allow_headers=[API_KEY_HEADER],
            expose_headers=[NEXT_CURSOR_HEADER, "ETag", "Retry-After"],
        )
    app.add_middleware(HttpMetrics)
    for data in (router, market.router, analytics.router, udf.router, sse.router):
        app.include_router(data, dependencies=[Depends(authorize)])
    app.include_router(public)
    app.mount("/metrics", make_asgi_app())
    return app


def _bounds(
    start: str | None, end: str | None, cursor: int | None, width: int, *, newest_first: bool
) -> tuple[int, int]:
    end_ms = parse_time(end) if end else now_ms()
    if newest_first:
        start_ms = parse_time(start) if start else EARLIEST_MS
        end_ms = min(end_ms, cursor) if cursor is not None else end_ms
    elif cursor is not None:
        start_ms = cursor
    else:
        start_ms = parse_time(start) if start else max(end_ms - width, EARLIEST_MS)
    if start_ms >= end_ms:
        raise HTTPException(422, "`from` must be before `to`")
    return start_ms, end_ms


@router.get("/v1/candles", response_model=FilledCandlesResponse | CandlesResponse)
async def candles(
    request: Request,
    *,
    symbol: str,
    tf: Timeframe,
    start: Annotated[str | None, Query(alias="from")] = None,
    end: Annotated[str | None, Query(alias="to")] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_LIMIT)] = 1_000,
    fill: Literal["flat"] | None = None,
    cursor: Annotated[int | None, Query(ge=EARLIEST_MS, le=LATEST_MS)] = None,
    closed: bool = False,
    order: Literal["asc", "desc"] = "asc",
    output: Annotated[Literal["json", "csv", "ndjson"], Query(alias="format")] = "json",
) -> Response:
    """Candles with ``from <= time < to``, oldest first.

    ``from`` and ``to`` take epoch milliseconds or ISO 8601. ``to`` defaults to
    now and ``from`` to ``limit`` buckets before ``to``. ``fill=flat`` adds flat,
    zero-volume candles between real ones and lists them in ``filled``.

    When the range holds more than ``limit`` candles, ``next_cursor`` is set:
    repeat the request with it as ``cursor``, which then replaces ``from``.
    ``format=csv`` returns CSV and ``ndjson`` one candle a line, with the cursor in
    the ``X-Next-Cursor`` header.

    ``closed=true`` leaves out candles that can still change. ``order=desc`` starts
    from the newest; ``from`` is then open unless given, so sparse series fill a
    page, and ``cursor`` replaces ``to``.
    """
    state = request.app.state
    known_symbol(request, symbol)
    newest_first = order == "desc"
    if fill and (newest_first or closed):
        raise HTTPException(422, "`fill` works with neither `order=desc` nor `closed`")
    start_ms, end_ms = _bounds(start, end, cursor, limit * tf.ms, newest_first=newest_first)
    # One row more than asked, to know whether another page follows.
    options = {"closed_only": closed, "newest_first": newest_first}
    rows = await state.store.get_candles(
        symbol, tf, start_ms, end_ms, limit + 1, **{k: v for k, v in options.items() if v}
    )
    filled: list[int] | None = None
    next_cursor: int | None = None
    if fill is None:
        if len(rows) > limit:
            next_cursor = rows[limit - 1 if newest_first else limit].time
            rows = rows[:limit]
    else:
        newest = await state.store.latest_candle(symbol, tf)
        rows, filled = fill_flat(
            rows,
            tf,
            start_ms=start_ms,
            end_ms=end_ms,
            limit=limit,
            previous=await state.store.latest_candle(symbol, tf, before_ms=start_ms),
            newest=newest,
        )
        if len(rows) == limit and newest is not None:
            following = rows[-1].time + tf.ms
            if following < end_ms and following <= newest.time:
                next_cursor = following
    if output == "ndjson":
        return _ndjson(rows, filled, next_cursor)
    if output == "csv":
        return _csv(rows, filled, next_cursor)
    page = CandlesResponse(symbol=symbol, tf=tf, candles=rows, next_cursor=next_cursor)
    if filled is not None:
        page = FilledCandlesResponse(**dict(page), filled=filled)
    # Serialized here: FastAPI would validate every candle once more first.
    return Response(page.model_dump_json(), media_type="application/json")


@router.get("/v1/symbols")
async def symbols(request: Request) -> SymbolsResponse:
    """What a client may ask for: the configured symbols and every timeframe."""
    return SymbolsResponse(symbols=sorted(request.app.state.symbols), timeframes=list(Timeframe))


@public.get("/healthz")
async def healthz() -> dict[str, str]:
    """Liveness: the process is up and serving."""
    return {"status": "ok"}


@public.get("/readyz")
async def readyz(request: Request) -> JSONResponse:
    """Readiness: Redis and the database both answer."""
    state = request.app.state
    checks: dict[str, str] = {}
    for name, probe in (("redis", state.redis.ping), ("database", state.store.ping)):
        try:
            await asyncio.wait_for(probe(), timeout=2.0)
            checks[name] = "ok"
        except Exception as exc:  # any failure at all means "not ready"
            checks[name] = f"error: {exc.__class__.__name__}"
    ready = all(v == "ok" for v in checks.values())
    return JSONResponse({"ready": ready, **checks}, status_code=200 if ready else 503)


@public.websocket("/v1/ws")
async def ws(socket: WebSocket) -> None:
    """Subscribe with ``{"op": "subscribe", "channel": "candles:BTC-USDT:1m"}``.

    ``trades:BTC-USDT`` carries newly counted trades as an array per frame.

    With an API key set, send it as the ``X-API-Key`` header, or (browsers cannot
    set one) as a first message: ``{"op": "auth", "key": "..."}``.
    """
    state = socket.app.state
    access: Access = state.access
    given = socket.headers.get(API_KEY_HEADER) if access.keys else None
    # Only browsers send an origin.
    origin = socket.headers.get("origin") if access.ws_origins else None
    foreign = origin is not None and origin not in access.ws_origins
    if foreign or (given is not None and access.client(given) is None):
        await socket.close(code=1008)  # before accept: the handshake gets a 403
        return
    await socket.accept()
    if access.keys and given is None and not await _authenticate(socket, access):
        return
    hub: CandleHub = state.hub
    if access.ws_max_clients and hub.clients >= access.ws_max_clients:
        await socket.close(code=1013, reason="too many clients; try again later")
        return
    client = hub.connect()
    writer = asyncio.create_task(_write(socket, client))
    try:
        while True:
            request = await _receive_text(socket)
            reply, wanted = await _handle(
                hub, client, state.symbols, request, max_channels=state.ws_max_channels
            )
            await socket.send_text(json.dumps(reply))
            for channel in wanted.channels:
                if wanted.history:
                    client.offer(await _history(state.store, channel, wanted.history))
                if not wanted.delivery.closed_only:
                    await hub.send_snapshot(client, channel)
    except WebSocketDisconnect:
        pass
    finally:
        writer.cancel()
        # Whatever the writer ended with, it is not waited for: the client must leave the hub.
        await hub.leave(client)
        await asyncio.gather(writer, return_exceptions=True)


async def _authenticate(socket: WebSocket, access: Access) -> bool:
    """Wait for the ``auth`` message; anything else, or silence, closes the socket."""
    try:
        request = json.loads(await asyncio.wait_for(_receive_text(socket), AUTH_TIMEOUT_S))
        authorized = request["op"] == "auth" and access.client(request["key"]) is not None
    except WebSocketDisconnect:
        return False
    except (TimeoutError, ValueError, KeyError, TypeError, RecursionError):
        authorized = False
    if not authorized:
        await socket.send_text(json.dumps(_UNAUTHORIZED))
        await socket.close(code=1008)
        return False
    await socket.send_text(json.dumps({"op": "authenticated"}))
    return True


async def _receive_text(socket: WebSocket) -> str:
    """The next frame's text; a binary frame yields "", which `_handle` answers as an error.

    ``receive_text`` raises ``KeyError`` on a binary frame, which would drop the connection.
    """
    message = await socket.receive()
    if message["type"] == "websocket.disconnect":
        raise WebSocketDisconnect(message.get("code", 1000))
    return str(message.get("text") or "")


async def _write(socket: WebSocket, client: Client) -> None:
    try:
        while True:
            await socket.send_text(await client.next_frame())
    except ClientTooSlowError:
        log.info("disconnecting a client that fell behind")
        await socket.close(code=1013, reason="too slow; reconnect and reload")


async def _history(store: Backend, channel: str, count: int) -> str:
    match = CHANNEL_PATTERN.fullmatch(channel)
    assert match is not None  # `history` is refused for other channels
    rows = await store.get_candles(
        match["symbol"],
        Timeframe(match["tf"]),
        EARLIEST_MS,
        LATEST_MS,
        count,
        closed_only=True,
        newest_first=True,
    )
    candles = ",".join(candle.model_dump_json() for candle in reversed(rows))
    return f'{{"channel":"{channel}","history":[{candles}]}}'


async def _handle(
    hub: CandleHub, client: Client, known: frozenset[str], text: str, *, max_channels: int
) -> tuple[dict[str, Any], Subscription]:
    """The reply, and what was just subscribed."""
    nothing = Subscription(())
    try:
        request = json.loads(text)
        op = request["op"]
        if op == "ping":
            return {"op": "pong", "time": now_ms()}, nothing
        if op == "subscriptions":
            return {"op": "subscriptions", "channels": sorted(client.channels)}, nothing
        one = "channels" not in request
        asked = [request["channel"]] if one else list(request["channels"])
    except (ValueError, KeyError, TypeError, RecursionError):
        return {"op": "error", "error": 'expected {"op": ..., "channel": ...}'}, nothing
    subject = {"channel": asked[0]} if one else {"channels": asked}
    try:
        if op == "subscribe":
            wanted = parse_subscription(request, asked, known)
            if len(client.channels.union(wanted.channels)) > max_channels:
                raise RefusedError("too many subscriptions")
            for channel in wanted.channels:
                await hub.subscribe(client, channel, wanted.delivery)
        elif op == "unsubscribe":
            wanted = Subscription(expand_all(asked, known))
            for channel in wanted.channels:
                await hub.unsubscribe(client, channel)
        else:
            expand_all(asked, known)
            raise RefusedError(f"unknown op {op!r}")
    except RefusedError as exc:
        return {"op": "error", **subject, "error": str(exc)}, nothing
    if not one or wanted.channels != tuple(asked):
        subject = {"channels": list(wanted.channels)}
    return {"op": f"{op}d", **subject}, wanted if op == "subscribe" else nothing
