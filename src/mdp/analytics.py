"""Series and figures derived from the stored candles at read time; nothing here is stored."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel

from mdp.indicators import Indicator
from mdp.market import percent
from mdp.params import (
    DAY_MS,
    Backend,
    ConditionalRoute,
    coarsest,
    known_symbol,
    now_ms,
    origin_of,
    parse_interval,
    parse_time,
    time_range,
)
from mdp.schema import EXACT, Bar, Candle, DecimalStr
from mdp.timeframes import BASE_TIMEFRAME, Timeframe

MAX_BUCKETS = 1_000
_MAX_CANDLES_READ = 200_000
_MAX_INDICATORS = 10
_YEAR_MS = 366 * DAY_MS
_MINUTE_MS = BASE_TIMEFRAME.ms

router = APIRouter(route_class=ConditionalRoute)


class LatestResponse(BaseModel):
    tf: Timeframe
    candles: dict[str, Candle]


@router.get("/v1/candles/latest")
async def latest(request: Request, tf: Timeframe, symbols: str | None = None) -> LatestResponse:
    """The current candle of each of ``symbols`` (comma-separated; all of them by default)."""
    asked = sorted(request.app.state.symbols) if symbols is None else symbols.split(",")
    names = [known_symbol(request, s) for s in dict.fromkeys(asked)]
    found = await request.app.state.store.latest_candles(names, tf)
    return LatestResponse(tf=tf, candles={s: found[s] for s in names if s in found})


class ResampleResponse(BaseModel):
    symbol: str
    interval: str
    candles: list[Bar]


def _readable(tf: Timeframe, start_ms: int, end_ms: int) -> None:
    if (end_ms - start_ms) // tf.ms > _MAX_CANDLES_READ:
        raise HTTPException(
            422, f"that would read more than {_MAX_CANDLES_READ} {tf} candles; ask for less"
        )


async def resampled(
    store: Backend, symbol: str, width_ms: int, start_ms: int, end_ms: int
) -> list[Bar]:
    """Buckets of ``width_ms`` that open in ``[start_ms, end_ms)``, each of them whole."""
    origin = origin_of(width_ms)
    first = start_ms + (origin - start_ms) % width_ms
    last = end_ms + (origin - end_ms) % width_ms
    if first >= last:
        return []
    tf = coarsest(width_ms, origin)
    _readable(tf, first, last)
    bars = await store.resample(symbol, tf, width_ms, origin_ms=origin, start_ms=first, end_ms=last)
    if not bars or not bars[-1].closed:
        return bars
    # Its candles so far are closed, but the bucket itself may have minutes to come.
    ends = bars[-1].time + width_ms
    newest = await store.latest_candle(symbol, BASE_TIMEFRAME)
    over = (newest is not None and newest.time >= ends) or now_ms() >= ends + _MINUTE_MS
    return bars if over else [*bars[:-1], bars[-1].model_copy(update={"closed": False})]


@router.get("/v1/resample")
async def resample(
    request: Request,
    *,
    symbol: str,
    interval: str,
    start: Annotated[str | None, Query(alias="from")] = None,
    end: Annotated[str | None, Query(alias="to")] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_BUCKETS)] = 500,
) -> ResampleResponse:
    """Candles of any width in minutes, hours, days or weeks: ``3m``, ``6h``, ``1w``.

    Weeks start on Monday, everything else counts from the epoch, in UTC. ``from``
    defaults to ``limit`` intervals before ``to``; a range holds at most 1000.
    """
    known_symbol(request, symbol)
    width = parse_interval(interval, name="interval", longest_ms=_YEAR_MS)
    start_ms, end_ms = time_range(
        start, end, default_ms=limit * width, longest_ms=MAX_BUCKETS * width
    )
    bars = await resampled(request.app.state.store, symbol, width, start_ms, end_ms)
    return ResampleResponse(symbol=symbol, interval=interval, candles=bars)


class SummaryResponse(BaseModel):
    symbol: str
    start: int
    end: int
    change: DecimalStr
    change_percent: DecimalStr
    bar: Bar


@router.get("/v1/summary")
async def summary(
    request: Request,
    symbol: str,
    start: Annotated[str | None, Query(alias="from")] = None,
    end: Annotated[str | None, Query(alias="to")] = None,
) -> SummaryResponse:
    """A whole range as one bar, with its volume-weighted average price.

    To the minute: ``from`` is rounded down and ``to`` up. The last 24 hours by
    default, at most 366 days; long ranges must start and end on the hour or day.
    """
    known_symbol(request, symbol)
    start_ms, end_ms = time_range(start, end, default_ms=DAY_MS, longest_ms=_YEAR_MS)
    start_ms -= start_ms % _MINUTE_MS
    end_ms += -end_ms % _MINUTE_MS
    tf = coarsest(start_ms, end_ms)
    _readable(tf, start_ms, end_ms)
    bars = await request.app.state.store.resample(
        symbol, tf, end_ms - start_ms, origin_ms=start_ms, start_ms=start_ms, end_ms=end_ms
    )
    if not bars:
        raise HTTPException(404, f"no candles for {symbol} in that range")
    [bar] = bars
    change = EXACT.subtract(bar.close, bar.open)
    return SummaryResponse(
        symbol=symbol,
        start=start_ms,
        end=end_ms,
        change=change,
        change_percent=percent(change, bar.open),
        bar=bar.model_copy(update={"closed": bar.closed and end_ms <= now_ms()}),
    )


class Gap(BaseModel):
    start: int
    end: int
    minutes: int


class GapsResponse(BaseModel):
    symbol: str
    missing: int
    gaps: list[Gap]


def join_minutes(minutes: list[int]) -> list[Gap]:
    """Runs of consecutive minutes; ``end`` is exclusive, like every range here."""
    missing = set(minutes)
    starts = [m for m in minutes if m - _MINUTE_MS not in missing]
    ends = [m for m in minutes if m + _MINUTE_MS not in missing]
    return [
        Gap(start=a, end=b + _MINUTE_MS, minutes=(b - a) // _MINUTE_MS + 1)
        for a, b in zip(starts, ends, strict=True)
    ]


async def find_gaps(store: Backend, symbol: str, start_ms: int, end_ms: int) -> list[Gap]:
    """Not counting the last whole minute, which may still be on its way."""
    end_ms = min(BASE_TIMEFRAME.floor(end_ms), BASE_TIMEFRAME.floor(now_ms()) - _MINUTE_MS)
    start_ms += -start_ms % _MINUTE_MS
    if start_ms >= end_ms:
        return []
    return join_minutes(await store.missing_minutes(symbol, start_ms, end_ms))


@router.get("/v1/gaps")
async def gaps(
    request: Request,
    symbol: str,
    start: Annotated[str | None, Query(alias="from")] = None,
    end: Annotated[str | None, Query(alias="to")] = None,
) -> GapsResponse:
    """Minutes without a candle after the first one in the range: no trades, or not received.

    The last 24 hours by default, at most 31 days.
    """
    known_symbol(request, symbol)
    start_ms, end_ms = time_range(start, end, default_ms=DAY_MS, longest_ms=31 * DAY_MS)
    found = await find_gaps(request.app.state.store, symbol, start_ms, end_ms)
    return GapsResponse(symbol=symbol, missing=sum(g.minutes for g in found), gaps=found)


class IndicatorPoint(BaseModel):
    time: int
    close: DecimalStr
    closed: bool
    values: dict[str, DecimalStr | None]


class IndicatorsResponse(BaseModel):
    symbol: str
    tf: Timeframe
    points: list[IndicatorPoint]


@router.get("/v1/indicators")
async def indicators(
    request: Request,
    *,
    symbol: str,
    tf: Timeframe,
    name: Annotated[list[str], Query(min_length=1, max_length=_MAX_INDICATORS)],
    end: Annotated[str | None, Query(alias="to")] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_BUCKETS)] = 200,
) -> IndicatorsResponse:
    """Indicators at the newest ``limit`` candles before ``to``, oldest first.

    Repeat ``name``: ``sma:20``, ``ema:50``, ``rsi:14``, ``atr:14``, ``vwap:20`` (rolling),
    ``bb:20:2``, ``macd:12:26:9``. A value is null until there is enough history. Enough
    earlier candles are read for the smoothed ones to settle.
    """
    known_symbol(request, symbol)
    try:
        asked = [Indicator.parse(text) for text in dict.fromkeys(name)]
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None
    end_ms = parse_time(end) if end else now_ms()
    rows = await request.app.state.store.get_candles(
        symbol, tf, 0, end_ms, limit + max(i.warm_up for i in asked), newest_first=True
    )
    rows = rows[::-1]
    series = {label: line for i in asked for label, line in i.compute(rows).items()}
    points = [
        IndicatorPoint(
            time=candle.time,
            close=candle.close,
            closed=candle.closed,
            values={label: line[at] for label, line in series.items()},
        )
        for at, candle in list(enumerate(rows))[-limit:]
    ]
    return IndicatorsResponse(symbol=symbol, tf=tf, points=points)


class ProfileLevel(BaseModel):
    low: DecimalStr
    high: DecimalStr
    volume: DecimalStr
    buy_volume: DecimalStr
    sell_volume: DecimalStr
    trades: int


class VolumeProfileResponse(BaseModel):
    symbol: str
    start: int
    end: int
    point_of_control: ProfileLevel | None  # the level that traded most
    levels: list[ProfileLevel]


@router.get("/v1/volume-profile")
async def volume_profile(
    request: Request,
    symbol: str,
    start: Annotated[str | None, Query(alias="from")] = None,
    end: Annotated[str | None, Query(alias="to")] = None,
    bins: Annotated[int, Query(ge=1, le=200)] = 24,
) -> VolumeProfileResponse:
    """Volume by price over the logged trades: the last hour by default, at most 24 hours.

    Equal steps from the lowest price to the highest; each includes its ``low``, and
    the last one its ``high`` too. Trades a repair fetched as candles are not in it.
    """
    known_symbol(request, symbol)
    start_ms, end_ms = time_range(start, end, default_ms=Timeframe.H1.ms, longest_ms=DAY_MS)
    found = await request.app.state.store.volume_profile(symbol, start_ms, end_ms, bins)
    levels = [
        ProfileLevel(
            low=level.low,
            high=level.high,
            volume=level.volume,
            buy_volume=level.buy_volume,
            sell_volume=EXACT.subtract(level.volume, level.buy_volume),
            trades=level.trades,
        )
        for level in found
    ]
    busiest = max(levels, key=lambda level: level.volume, default=None)
    return VolumeProfileResponse(
        symbol=symbol, start=start_ms, end=end_ms, point_of_control=busiest, levels=levels
    )
