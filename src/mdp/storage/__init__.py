"""Persistence: the trade log, the candles, and the aggregator's checkpoint.

The aggregator writes all three in **one transaction per batch**. That is what
turns at-least-once delivery from Redis into an exactly-once effect on the
candles: the trade log's ``(source, symbol, trade_id)`` key reports which trades in a
redelivered batch are genuinely new, and the candles and checkpoint that
include them commit or roll back together with them. See ADR 0002.
"""

from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Protocol

from mdp.schema import Bar, Candle, Side, Trade
from mdp.timeframes import Timeframe


@dataclass(frozen=True, slots=True)
class DayStats:
    """A window of 1m candles summed up."""

    time: int  # open time of the newest one
    open: Decimal
    last: Decimal
    high: Decimal
    low: Decimal
    volume: Decimal
    quote_volume: Decimal


@dataclass(frozen=True, slots=True)
class TradeFilter:
    """Which of a symbol's logged trades to read; ``None`` leaves a bound open."""

    start_ms: int | None = None
    end_ms: int | None = None
    after: tuple[datetime, str, str] | None = None  # time, id, source: only those behind it
    side: Side | None = None
    min_notional: Decimal | None = None


@dataclass(frozen=True, slots=True)
class PriceLevel:
    low: Decimal
    high: Decimal
    volume: Decimal
    buy_volume: Decimal
    trades: int


def price_levels(
    low: Decimal, high: Decimal, bins: int, filled: Mapping[int, tuple[Decimal, Decimal, int]]
) -> list[PriceLevel]:
    """Every step from ``low`` to ``high``, with what ``filled`` holds by index."""
    if low == high:
        bins = 1
    step = (high - low) / bins
    edges = [*(low + step * i for i in range(bins)), high]
    empty = (Decimal(0), Decimal(0), 0)
    return [PriceLevel(edges[i], edges[i + 1], *filled.get(i, empty)) for i in range(bins)]


class StoreTransaction(Protocol):
    async def insert_trades(self, trades: Sequence[Trade]) -> list[Trade]:
        """Log the trades; return only those not already logged, first copy of each."""
        ...

    async def logged(self, trades: Sequence[Trade]) -> set[tuple[str, str, str]]:
        """The keys of those trades that are already in the log."""
        ...

    async def lock_symbols(self, symbols: Sequence[str]) -> None:
        """Until the transaction ends, no other one holding these symbols' locks runs."""
        ...

    async def load_states(self, symbols: Sequence[str]) -> dict[str, dict[str, Any]]:
        """Checkpoints as this transaction sees them."""
        ...

    async def from_minutes(self, candles: Sequence[Candle]) -> list[Candle]:
        """These higher candles as their stored 1m ones make them, closed.

        In no particular order, and leaving out any that has no 1m candle.
        """
        ...

    async def rollup(self, symbol: str, tf: Timeframe, start_ms: int, end_ms: int) -> int:
        """``Store.rollup``, inside this transaction."""
        ...

    async def upsert_candles(self, candles: Sequence[Candle]) -> None:
        """Write full candle snapshots. Replaying the same snapshot changes nothing."""
        ...

    async def save_states(self, states: Mapping[str, dict[str, Any]]) -> None:
        """Checkpoints by symbol."""
        ...

    async def add_events(self, candles: Sequence[Candle]) -> None:
        """Queue closed candles for the ``mdp:candles`` stream."""
        ...


class CandleReader(Protocol):
    async def get_candles(
        self,
        symbol: str,
        tf: Timeframe,
        start_ms: int,
        end_ms: int,
        limit: int,
        *,
        closed_only: bool = False,
        newest_first: bool = False,
    ) -> list[Candle]:
        """Candles with ``start_ms <= time < end_ms``, oldest first unless told otherwise."""
        ...

    async def latest_candles(self, symbols: Sequence[str], tf: Timeframe) -> dict[str, Candle]:
        """Each symbol's newest candle; symbols with none are absent."""
        ...

    async def resample(
        self,
        symbol: str,
        tf: Timeframe,
        width_ms: int,
        *,
        origin_ms: int,
        start_ms: int,
        end_ms: int,
    ) -> list[Bar]:
        """``tf`` candles in ``[start_ms, end_ms)`` as buckets of ``width_ms``, oldest first.

        Buckets are counted from ``origin_ms``; one is closed if all it is made of is.
        """
        ...

    async def recent_trades(self, symbol: str, limit: int) -> list[Trade]:
        """The newest ``limit`` logged trades, oldest first."""
        ...

    async def get_trades(
        self, symbol: str, where: TradeFilter, limit: int, *, newest: bool = False
    ) -> list[Trade]:
        """The first (or ``newest``) ``limit`` matching trades, oldest first either way."""
        ...

    async def volume_profile(
        self, symbol: str, start_ms: int, end_ms: int, bins: int
    ) -> list[PriceLevel]:
        """Logged volume by price: equal steps from the lowest price to the highest."""
        ...

    async def day_stats(
        self, symbols: Sequence[str], start_ms: int, end_ms: int
    ) -> dict[str, DayStats]:
        """The 1m candles in ``[start_ms, end_ms)`` summed up; symbols with none are absent."""
        ...

    async def latest_candle(
        self, symbol: str, tf: Timeframe, before_ms: int | None = None
    ) -> Candle | None:
        """The newest candle, or the newest with ``time < before_ms``."""
        ...


class Store(CandleReader, Protocol):
    def transaction(self) -> AbstractAsyncContextManager[StoreTransaction]: ...

    async def load_states(self, symbols: Sequence[str]) -> dict[str, dict[str, Any]]: ...

    async def missing_minutes(self, symbol: str, start_ms: int, end_ms: int) -> list[int]:
        """1m buckets in ``[start_ms, end_ms)`` with no candle, after the first one that has."""
        ...

    async def rollup(self, symbol: str, tf: Timeframe, start_ms: int, end_ms: int) -> int:
        """Rebuild the ``tf`` candles covering ``[start_ms, end_ms)`` from 1m ones, as closed.

        Both bounds are rounded down to ``tf``, so only whole buckets ending by
        ``end_ms`` are written. Returns how many candles were written.
        """
        ...

    async def ping(self) -> None: ...

    async def pending_events(self, symbols: Sequence[str], limit: int) -> list[tuple[int, str]]:
        """Queued candles as ``(id, JSON)``, oldest first."""
        ...

    async def delete_events(self, ids: Sequence[int]) -> None: ...

    async def close(self) -> None: ...
