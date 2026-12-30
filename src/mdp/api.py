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
from fastapi.responses import JSONResponse, Response
from fastapi.security import APIKeyHeader
from prometheus_client import make_asgi_app
from pydantic import BaseModel

from mdp import __version__
from mdp.fill import fill_flat
from mdp.hub import (
    CHANNEL_PATTERN,
    TRADE_CHANNEL_PATTERN,
    CandleHub,
    Client,
    ClientTooSlowError,
)
from mdp.schema import Candle, DecimalStr, Trade
from mdp.storage import CandleReader, DayStats
from mdp.timeframes import Timeframe, from_ms, to_ms

log = logging.getLogger(__name__)

MAX_LIMIT = 5_000
MAX_CHANNELS_PER_CLIENT = 50
API_KEY_HEADER = "X-API-Key"
AUTH_TIMEOUT_S = 10.0
_EARLIEST_MS = to_ms(datetime.min.replace(tzinfo=UTC))
_LATEST_MS = to_ms(datetime.max.replace(tzinfo=UTC))
_UNAUTHORIZED = {"op": "error", "error": "unauthorized"}
_api_key_header = APIKeyHeader(name=API_KEY_HEADER, auto_error=False)


class Backend(CandleReader, Protocol):
    async def ping(self) -> None: ...


type Resources = Callable[[], AbstractAsyncContextManager[tuple[Backend, aioredis.Redis]]]


class CandlesResponse(BaseModel):
    symbol: str
    tf: Timeframe
    candles: list[Candle]
    next_cursor: int | None = None  # pass as `cursor` for the next page


class TradesResponse(BaseModel):
    symbol: str
    trades: list[Trade]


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
MAX_TRADES = 1_000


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
    headers = {} if next_cursor is None else {NEXT_CURSOR_HEADER: str(next_cursor)}
    return Response("\r\n".join(lines) + "\r\n", media_type="text/csv", headers=headers)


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
            expose_headers=[NEXT_CURSOR_HEADER],
        )
    app.state.api_key = api_key
    app.include_router(router, dependencies=[Depends(_require_key)])
    app.include_router(public)
    app.mount("/metrics", make_asgi_app())
    return app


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
    cursor: Annotated[int | None, Query(ge=_EARLIEST_MS, le=_LATEST_MS)] = None,
    output: Annotated[Literal["json", "csv"], Query(alias="format")] = "json",
) -> FilledCandlesResponse | CandlesResponse | Response:
    """Candles with ``from <= time < to``, oldest first.

    ``from`` and ``to`` take epoch milliseconds or ISO 8601. ``to`` defaults to
    now and ``from`` to ``limit`` buckets before ``to``. ``fill=flat`` adds flat,
    zero-volume candles between real ones and lists them in ``filled``.

    When the range holds more than ``limit`` candles, ``next_cursor`` is set:
    repeat the request with it as ``cursor``, which then replaces ``from``.
    ``format=csv`` returns CSV, with the cursor in the ``X-Next-Cursor`` header.
    """
    state = request.app.state
    _known_symbol(request, symbol)
    end_ms = parse_time(end) if end else to_ms(datetime.now(UTC))
    if cursor is not None:
        start_ms = cursor
    else:
        start_ms = parse_time(start) if start else max(end_ms - limit * tf.ms, _EARLIEST_MS)
    if start_ms >= end_ms:
        raise HTTPException(422, "`from` must be before `to`")
    # One row more than asked, to know whether another page follows.
    rows = await state.store.get_candles(symbol, tf, start_ms, end_ms, limit + 1)
    filled: list[int] | None = None
    next_cursor: int | None = None
    if fill is None:
        if len(rows) > limit:
            next_cursor, rows = rows[limit].time, rows[:limit]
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
    if output == "csv":
        return _csv(rows, filled, next_cursor)
    if filled is None:
        return CandlesResponse(symbol=symbol, tf=tf, candles=rows, next_cursor=next_cursor)
    return FilledCandlesResponse(
        symbol=symbol, tf=tf, candles=rows, filled=filled, next_cursor=next_cursor
    )


@router.get("/v1/trades")
async def trades(
    request: Request,
    symbol: str,
    limit: Annotated[int, Query(ge=1, le=MAX_TRADES)] = 100,
) -> TradesResponse:
    """The newest counted trades, oldest first. The log keeps seven days."""
    _known_symbol(request, symbol)
    rows = await request.app.state.store.recent_trades(symbol, limit)
    return TradesResponse(symbol=symbol, trades=rows)


class TickersResponse(BaseModel):
    tickers: list[TickerResponse]


@router.get("/v1/tickers")
async def tickers(request: Request) -> TickersResponse:
    """``/v1/ticker`` for every symbol; one that did not trade in 24 hours is left out."""
    stats = await _day_stats(request.app.state.store, sorted(request.app.state.symbols))
    return TickersResponse(tickers=[_ticker(s, stats[s]) for s in sorted(stats)])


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

    ``trades:BTC-USDT`` carries newly counted trades as an array per frame.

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


async def _handle(hub: CandleHub, client: Client, known: frozenset[str], text: str) -> Any:
    try:
        request = json.loads(text)
        op, channel = request["op"], request["channel"]
    except (ValueError, KeyError, TypeError, RecursionError):
        return {"op": "error", "error": 'expected {"op": ..., "channel": ...}'}
    match = None
    if isinstance(channel, str):
        match = CHANNEL_PATTERN.fullmatch(channel) or TRADE_CHANNEL_PATTERN.fullmatch(channel)
    if match is None or match["symbol"] not in known:
        return {"op": "error", "channel": channel, "error": "unknown channel"}
    if op == "subscribe":
        if channel not in client.channels and len(client.channels) >= MAX_CHANNELS_PER_CLIENT:
            return {"op": "error", "channel": channel, "error": "too many subscriptions"}
        await hub.subscribe(client, channel)
        return {"op": "subscribed", "channel": channel}
    if op == "unsubscribe":
        await hub.unsubscribe(client, channel)
        return {"op": "unsubscribed", "channel": channel}
    return {"op": "error", "channel": channel, "error": f"unknown op {op!r}"}
