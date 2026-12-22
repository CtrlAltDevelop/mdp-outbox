"""The HTTP face of the pipeline: candle history over REST, live candles over WebSocket.

REST ``GET /v1/candles`` reads TimescaleDB; the WebSocket at ``/v1/ws`` relays
the aggregator's snapshots through the ``CandleHub``. A client loads history
first, then subscribes: it is sent the current candle, and whatever changes after
that arrives as the next snapshot, so there is no gap to stitch.
"""

from __future__ import annotations

import asyncio
import hmac
import json
import logging
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Any, Literal, Protocol

import redis.asyncio as aioredis
from fastapi import (
    APIRouter,
    Depends,
    FastAPI,
    HTTPException,
    Query,
    Request,
    Security,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.security import APIKeyHeader
from prometheus_client import make_asgi_app
from pydantic import BaseModel

from mdp import __version__
from mdp.fill import fill_flat
from mdp.hub import CHANNEL_PATTERN, CandleHub, Client, ClientTooSlowError
from mdp.schema import Candle, DecimalStr
from mdp.storage import CandleReader, DayStats
from mdp.timeframes import Timeframe, from_ms, to_ms

log = logging.getLogger(__name__)

MAX_LIMIT = 5_000
MAX_CHANNELS_PER_CLIENT = 50
API_KEY_HEADER = "X-API-Key"
AUTH_TIMEOUT_S = 10.0
_EARLIEST_MS = to_ms(datetime.min.replace(tzinfo=UTC))
_UNAUTHORIZED = {"op": "error", "error": "unauthorized"}
_api_key_header = APIKeyHeader(name=API_KEY_HEADER, auto_error=False)


class Backend(CandleReader, Protocol):
    async def ping(self) -> None: ...

    async def day_stats(
        self, symbols: Sequence[str], start_ms: int, end_ms: int
    ) -> dict[str, DayStats]: ...


type Resources = Callable[[], AbstractAsyncContextManager[tuple[Backend, aioredis.Redis]]]


class CandlesResponse(BaseModel):
    symbol: str
    tf: Timeframe
    candles: list[Candle]


class FilledCandlesResponse(CandlesResponse):
    filled: list[int]  # the `time` of every candle that was made up


def parse_time(value: str) -> int:
    """Epoch milliseconds, or an ISO 8601 timestamp (UTC unless it says otherwise)."""
    try:
        if value.lstrip("-").isdigit():
            ms = int(value)
        else:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            ms = to_ms(parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC))
        from_ms(ms)  # out of datetime's range: refuse it here, not as a 500 later
    except (ValueError, OverflowError):
        raise HTTPException(422, f"not a timestamp: {value!r}") from None
    return ms


class SymbolsResponse(BaseModel):
    symbols: list[str]
    timeframes: list[Timeframe]


def _matches(expected: str, given: object) -> bool:
    """Constant-time comparison, so response times do not leak the key."""
    if not isinstance(given, str):
        return False
    return hmac.compare_digest(given.encode(errors="surrogatepass"), expected.encode())


def _known_symbol(request: Request, symbol: str) -> str:
    known: frozenset[str] = request.app.state.symbols
    if symbol not in known:
        raise HTTPException(404, f"unknown symbol {symbol!r}; serving {sorted(known)}")
    return symbol


def _require_key(
    request: Request, given: Annotated[str | None, Security(_api_key_header)] = None
) -> None:
    expected: str = request.app.state.api_key
    if expected and not _matches(expected, given):
        raise HTTPException(401, "missing or wrong API key")


class TickerResponse(BaseModel):
    """A rolling 24 hours, at minute granularity."""

    symbol: str
    time: int  # open time of the newest 1m candle
    last: DecimalStr
    change: DecimalStr  # since the open of the first candle in the window
    change_percent: DecimalStr
    high: DecimalStr
    low: DecimalStr
    volume: DecimalStr
    quote_volume: DecimalStr


router = APIRouter()  # data: behind the API key, when one is set
public = APIRouter()  # probes, and the WebSocket, which checks the key itself


def create_app(
    resources: Resources,
    symbols: Sequence[str],
    *,
    api_key: str = "",
    cors_origins: Sequence[str] = (),
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        async with resources() as (store, redis):
            hub = CandleHub(redis, latest=store.latest_candle)
            await hub.start()
            app.state.store, app.state.redis, app.state.hub = store, redis, hub
            try:
                yield
            finally:
                await hub.stop()

    app = FastAPI(title="Market Data Pipeline", version=__version__, lifespan=lifespan)
    app.state.symbols = frozenset(symbols)
    if cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(cors_origins),
            allow_methods=["GET"],
            allow_headers=[API_KEY_HEADER],
        )
    app.state.api_key = api_key
    app.include_router(router, dependencies=[Depends(_require_key)])
    app.include_router(public)
    app.mount("/metrics", make_asgi_app())
    return app


@router.get("/v1/candles")
async def candles(
    request: Request,
    *,
    symbol: str,
    tf: Timeframe,
    start: Annotated[str | None, Query(alias="from")] = None,
    end: Annotated[str | None, Query(alias="to")] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_LIMIT)] = 1_000,
    fill: Literal["flat"] | None = None,
) -> FilledCandlesResponse | CandlesResponse:
    """Candles with ``from <= time < to``, oldest first.

    ``from`` and ``to`` take epoch milliseconds or ISO 8601. ``to`` defaults to
    now and ``from`` to ``limit`` buckets before ``to``. ``fill=flat`` adds flat,
    zero-volume candles between real ones and lists them in ``filled``.
    """
    state = request.app.state
    _known_symbol(request, symbol)
    end_ms = parse_time(end) if end else to_ms(datetime.now(UTC))
    start_ms = parse_time(start) if start else max(end_ms - limit * tf.ms, _EARLIEST_MS)
    if start_ms >= end_ms:
        raise HTTPException(422, "`from` must be before `to`")
    rows = await state.store.get_candles(symbol, tf, start_ms, end_ms, limit)
    if fill is None:
        return CandlesResponse(symbol=symbol, tf=tf, candles=rows)
    rows, filled = fill_flat(
        rows,
        tf,
        start_ms=start_ms,
        end_ms=end_ms,
        limit=limit,
        previous=await state.store.latest_candle(symbol, tf, before_ms=start_ms),
        newest=await state.store.latest_candle(symbol, tf),
    )
    return FilledCandlesResponse(symbol=symbol, tf=tf, candles=rows, filled=filled)


@router.get("/v1/ticker")
async def ticker(request: Request, symbol: str) -> TickerResponse:
    """Last price, 24h change, high, low and volume."""
    _known_symbol(request, symbol)
    stats = await _day_stats(request.app.state.store, [symbol])
    if symbol not in stats:
        raise HTTPException(404, f"no trades for {symbol} in the last 24 hours")
    return _ticker(symbol, stats[symbol])


async def _day_stats(store: Backend, symbols: Sequence[str]) -> dict[str, DayStats]:
    end_ms = Timeframe.M1.floor(to_ms(datetime.now(UTC))) + Timeframe.M1.ms
    return await store.day_stats(symbols, end_ms - Timeframe.D1.ms, end_ms)


def _ticker(symbol: str, day: DayStats) -> TickerResponse:
    change = day.last - day.open
    return TickerResponse(
        symbol=symbol,
        time=day.time,
        last=day.last,
        change=change,
        change_percent=Decimal(format(change / day.open * 100, ".4f")),
        high=day.high,
        low=day.low,
        volume=day.volume,
        quote_volume=day.quote_volume,
    )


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

    With an API key set, send it as the ``X-API-Key`` header, or (browsers cannot
    set one) as a first message: ``{"op": "auth", "key": "..."}``.
    """
    expected: str = socket.app.state.api_key
    given = socket.headers.get(API_KEY_HEADER) if expected else None
    if given is not None and not _matches(expected, given):
        await socket.close(code=1008)  # before accept: the handshake gets a 403
        return
    await socket.accept()
    if expected and given is None and not await _authenticate(socket, expected):
        return
    hub: CandleHub = socket.app.state.hub
    symbols: frozenset[str] = socket.app.state.symbols
    client = hub.connect()
    writer = asyncio.create_task(_write(socket, client))
    try:
        while True:
            reply = await _handle(hub, client, symbols, await _receive_text(socket))
            await socket.send_text(json.dumps(reply))
            if reply["op"] == "subscribed":
                await hub.send_snapshot(client, reply["channel"])
    except WebSocketDisconnect:
        pass
    finally:
        writer.cancel()
        # The writer may already have died sending to a closed socket; whatever
        # it ended with, the client must still leave the hub.
        await asyncio.gather(writer, return_exceptions=True)
        await hub.disconnect(client)


async def _authenticate(socket: WebSocket, expected: str) -> bool:
    """Wait for the ``auth`` message; anything else, or silence, closes the socket."""
    try:
        request = json.loads(await asyncio.wait_for(_receive_text(socket), AUTH_TIMEOUT_S))
        authorized = request["op"] == "auth" and _matches(expected, request["key"])
    except WebSocketDisconnect:
        return False
    except (TimeoutError, ValueError, KeyError, TypeError):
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


async def _handle(hub: CandleHub, client: Client, known: frozenset[str], text: str) -> Any:
    try:
        request = json.loads(text)
        op, channel = request["op"], request["channel"]
    except (ValueError, KeyError, TypeError):
        return {"op": "error", "error": 'expected {"op": ..., "channel": ...}'}
    match = CHANNEL_PATTERN.match(channel) if isinstance(channel, str) else None
    if match is None or match["symbol"] not in known:
        return {"op": "error", "channel": channel, "error": "unknown channel"}
    if op == "subscribe":
        if len(client.channels) >= MAX_CHANNELS_PER_CLIENT:
            return {"op": "error", "channel": channel, "error": "too many subscriptions"}
        await hub.subscribe(client, channel)
        return {"op": "subscribed", "channel": channel}
    if op == "unsubscribe":
        await hub.unsubscribe(client, channel)
        return {"op": "unsubscribed", "channel": channel}
    return {"op": "error", "channel": channel, "error": f"unknown op {op!r}"}
