"""The trade log and rolling tickers over REST."""

from __future__ import annotations

import base64
import json
from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel

from mdp.params import (
    DAY_MS,
    Backend,
    ConditionalRoute,
    known_symbol,
    now_ms,
    parse_interval,
    parse_time,
)
from mdp.schema import DecimalStr, Side, Trade
from mdp.storage import DayStats, TradeFilter
from mdp.timeframes import BASE_TIMEFRAME

MAX_TRADES = 1_000
_LONGEST_WINDOW_MS = 7 * DAY_MS
_MAX_CURSOR = 4_096

router = APIRouter(route_class=ConditionalRoute)


class TradesResponse(BaseModel):
    symbol: str
    trades: list[Trade]


class TradePageResponse(TradesResponse):
    next_cursor: str | None  # pass as `cursor` for the next page


class TickerResponse(BaseModel):
    """A rolling window (24 hours unless asked otherwise), at minute granularity."""

    symbol: str
    time: int  # open time of the newest 1m candle
    last: DecimalStr
    change: DecimalStr  # since the open of the first candle in the window
    change_percent: DecimalStr
    high: DecimalStr
    low: DecimalStr
    volume: DecimalStr
    quote_volume: DecimalStr


class TickersResponse(BaseModel):
    tickers: list[TickerResponse]


def _encode_cursor(trade: Trade) -> str:
    place = [trade.ts_exchange.isoformat(), trade.trade_id, trade.source]
    return base64.urlsafe_b64encode(json.dumps(place).encode()).decode()


def _decode_cursor(cursor: str) -> tuple[datetime, str, str]:
    try:
        time, trade_id, source = json.loads(base64.urlsafe_b64decode(cursor))
        after = datetime.fromisoformat(time)
        text = f"{trade_id}{source}"
        text.encode()  # a lone surrogate, or a NUL below, would be a database error
        if after.tzinfo is None or "\0" in text or not isinstance(trade_id, str):
            raise ValueError
    except (ValueError, TypeError, RecursionError):
        raise HTTPException(422, "not a cursor from this endpoint") from None
    return after, trade_id, str(source)


@router.get("/v1/trades", response_model=TradePageResponse | TradesResponse)
async def trades(
    request: Request,
    *,
    symbol: str,
    limit: Annotated[int, Query(ge=1, le=MAX_TRADES)] = 100,
    start: Annotated[str | None, Query(alias="from")] = None,
    end: Annotated[str | None, Query(alias="to")] = None,
    cursor: Annotated[str | None, Query(max_length=_MAX_CURSOR)] = None,
    side: Side | None = None,
    min_notional: Annotated[
        Decimal | None, Query(gt=0, max_digits=40, decimal_places=20, allow_inf_nan=False)
    ] = None,
) -> TradePageResponse | TradesResponse:
    """The newest counted trades, oldest first. The log keeps seven days.

    With ``from`` or ``cursor`` it pages forward instead: the first ``limit`` trades
    in the range, and ``next_cursor`` for the rest. ``side`` is the aggressor's and
    ``min_notional`` the least price times quantity.
    """
    known_symbol(request, symbol)
    store: Backend = request.app.state.store
    where = TradeFilter(
        start_ms=parse_time(start) if start else None,
        end_ms=parse_time(end) if end else None,
        after=_decode_cursor(cursor) if cursor else None,
        side=side,
        min_notional=min_notional,
    )
    if start is None and cursor is None:
        rows = await store.get_trades(symbol, where, limit, newest=True)
        return TradesResponse(symbol=symbol, trades=rows)
    if where.start_ms is not None and where.end_ms is not None and where.start_ms >= where.end_ms:
        raise HTTPException(422, "`from` must be before `to`")
    rows = await store.get_trades(symbol, where, limit + 1)
    more = len(rows) > limit
    rows = rows[:limit]
    return TradePageResponse(
        symbol=symbol, trades=rows, next_cursor=_encode_cursor(rows[-1]) if more else None
    )


@router.get("/v1/tickers")
async def tickers(
    request: Request,
    window: str = "24h",
    sort: Literal["symbol", "change_percent", "volume", "quote_volume"] = "symbol",
    limit: Annotated[int | None, Query(ge=1, le=1_000)] = None,
) -> TickersResponse:
    """``/v1/ticker`` for every symbol; one that did not trade in the window is left out.

    ``sort`` by a number puts the largest first, and ``limit`` keeps the top ones.
    """
    stats = await _stats(request.app.state.store, sorted(request.app.state.symbols), window)
    rows = [_ticker(s, stats[s]) for s in sorted(stats)]
    if sort != "symbol":
        rows.sort(key=lambda t: Decimal(getattr(t, sort)), reverse=True)
    return TickersResponse(tickers=rows[:limit])


@router.get("/v1/ticker")
async def ticker(request: Request, symbol: str, window: str = "24h") -> TickerResponse:
    """Last price, and the change, high, low and volume over ``window`` (up to ``7d``)."""
    known_symbol(request, symbol)
    stats = await _stats(request.app.state.store, [symbol], window)
    if symbol not in stats:
        span = "24 hours" if window == "24h" else window
        raise HTTPException(404, f"no trades for {symbol} in the last {span}")
    return _ticker(symbol, stats[symbol])


async def _stats(store: Backend, symbols: Sequence[str], window: str) -> dict[str, DayStats]:
    width = parse_interval(window, name="window", longest_ms=_LONGEST_WINDOW_MS)
    end_ms = BASE_TIMEFRAME.floor(now_ms()) + BASE_TIMEFRAME.ms
    return await store.day_stats(symbols, end_ms - width, end_ms)


def _ticker(symbol: str, day: DayStats) -> TickerResponse:
    change = day.last - day.open
    return TickerResponse(
        symbol=symbol,
        time=day.time,
        last=day.last,
        change=change,
        change_percent=percent(change, day.open),
        high=day.high,
        low=day.low,
        volume=day.volume,
        quote_volume=day.quote_volume,
    )


def percent(change: Decimal, since: Decimal) -> Decimal:
    return Decimal(format(change / since * 100, ".4f"))
