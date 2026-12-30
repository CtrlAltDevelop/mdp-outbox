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
from decimal import Decimal
from typing import Any, Protocol

from mdp.schema import Candle, Trade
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


class CandleReader(Protocol):
    async def get_candles(
        self, symbol: str, tf: Timeframe, start_ms: int, end_ms: int, limit: int
    ) -> list[Candle]:
        """Candles with ``start_ms <= time < end_ms``, oldest first."""
        ...

    async def recent_trades(self, symbol: str, limit: int) -> list[Trade]:
        """The newest ``limit`` logged trades, oldest first."""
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

    async def close(self) -> None: ...
