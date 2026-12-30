"""An in-process store with the same transactional contract as TimescaleDB.

Used by the tests, the benchmarks and a database-free demo. Writes inside a
transaction are buffered and applied only if the block exits cleanly, so a test
can crash the aggregator mid-batch and see exactly what a real rollback leaves.
"""

from __future__ import annotations

import copy
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any

from mdp.schema import Candle, Trade, roll_up
from mdp.storage import DayStats
from mdp.timeframes import BASE_TIMEFRAME, Timeframe

type CandleKey = tuple[str, Timeframe, int]


class _MemoryTransaction:
    def __init__(self, store: MemoryStore) -> None:
        self._store = store
        self.trades: dict[tuple[str, str, str], Trade] = {}
        self.candles: dict[CandleKey, Candle] = {}
        self.states: dict[str, dict[str, Any]] = {}

    async def insert_trades(self, trades: Sequence[Trade]) -> list[Trade]:
        fresh: list[Trade] = []
        for trade in trades:
            if trade.key in self._store.trades or trade.key in self.trades:
                continue
            self.trades[trade.key] = trade
            fresh.append(trade)
        return fresh

    async def logged(self, trades: Sequence[Trade]) -> set[tuple[str, str, str]]:
        return {t.key for t in trades} & (self._store.trades.keys() | self.trades.keys())

    async def lock_symbols(self, symbols: Sequence[str]) -> None:
        return None  # one process, and writes apply all at once on commit

    async def load_states(self, symbols: Sequence[str]) -> dict[str, dict[str, Any]]:
        merged = self._store.states | self.states
        return {s: copy.deepcopy(merged[s]) for s in symbols if s in merged}

    def _minutes(self, symbol: str, start_ms: int, end_ms: int) -> list[Candle]:
        merged = self._store.candles | self.candles
        return sorted(
            (
                c
                for (s, tf, time), c in merged.items()
                if s == symbol and tf is BASE_TIMEFRAME and start_ms <= time < end_ms
            ),
            key=lambda c: c.time,
        )

    async def from_minutes(self, candles: Sequence[Candle]) -> list[Candle]:
        return [
            roll_up(c.tf, minutes)
            for c in candles
            if (minutes := self._minutes(c.symbol, c.time, c.time + c.tf.ms))
        ]

    async def rollup(self, symbol: str, tf: Timeframe, start_ms: int, end_ms: int) -> int:
        groups: dict[int, list[Candle]] = {}
        for minute in self._minutes(symbol, tf.floor(start_ms), tf.floor(end_ms)):
            groups.setdefault(tf.floor(minute.time), []).append(minute)
        self.candles.update({(symbol, tf, t): roll_up(tf, group) for t, group in groups.items()})
        return len(groups)

    async def upsert_candles(self, candles: Sequence[Candle]) -> None:
        for candle in candles:
            current = self.candles.get(candle.key) or self._store.candles.get(candle.key)
            # Same guard as the SQL upsert: an open snapshot never reopens a closed candle.
            if current is not None and current.closed and not candle.closed:
                continue
            self.candles[candle.key] = candle

    async def save_states(self, states: Mapping[str, dict[str, Any]]) -> None:
        self.states.update(copy.deepcopy(dict(states)))


class MemoryStore:
    def __init__(self) -> None:
        self.trades: dict[tuple[str, str, str], Trade] = {}
        self.candles: dict[CandleKey, Candle] = {}
        self.states: dict[str, dict[str, Any]] = {}

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[_MemoryTransaction]:
        tx = _MemoryTransaction(self)
        yield tx
        self.trades.update(tx.trades)
        self.candles.update(tx.candles)
        self.states.update(tx.states)

    async def load_states(self, symbols: Sequence[str]) -> dict[str, dict[str, Any]]:
        return {s: copy.deepcopy(self.states[s]) for s in symbols if s in self.states}

    async def get_candles(
        self, symbol: str, tf: Timeframe, start_ms: int, end_ms: int, limit: int
    ) -> list[Candle]:
        rows = sorted(
            (c for (s, t, time), c in self.candles.items() if s == symbol and t is tf),
            key=lambda c: c.time,
        )
        return [c for c in rows if start_ms <= c.time < end_ms][:limit]

    async def recent_trades(self, symbol: str, limit: int) -> list[Trade]:
        rows = sorted(
            (t for t in self.trades.values() if t.symbol == symbol),
            key=lambda t: (t.ts_exchange, len(t.trade_id), t.trade_id),
        )
        return rows[-limit:]

    async def day_stats(
        self, symbols: Sequence[str], start_ms: int, end_ms: int
    ) -> dict[str, DayStats]:
        out: dict[str, DayStats] = {}
        for symbol in symbols:
            rows = await self.get_candles(
                symbol, BASE_TIMEFRAME, start_ms, end_ms, len(self.candles)
            )
            if rows:
                day = roll_up(BASE_TIMEFRAME, rows)
                out[symbol] = DayStats(
                    rows[-1].time,
                    day.open,
                    day.close,
                    day.high,
                    day.low,
                    day.volume,
                    day.quote_volume,
                )
        return out

    async def latest_candle(
        self, symbol: str, tf: Timeframe, before_ms: int | None = None
    ) -> Candle | None:
        return max(
            (
                c
                for (s, t, time), c in self.candles.items()
                if s == symbol and t is tf and (before_ms is None or time < before_ms)
            ),
            key=lambda c: c.time,
            default=None,
        )

    async def missing_minutes(self, symbol: str, start_ms: int, end_ms: int) -> list[int]:
        step = BASE_TIMEFRAME.ms
        present = {
            time
            for (s, tf, time) in self.candles
            if s == symbol and tf is BASE_TIMEFRAME and start_ms <= time < end_ms
        }
        if not present:
            return []
        return [t for t in range(min(present), end_ms, step) if t not in present]

    async def rollup(self, symbol: str, tf: Timeframe, start_ms: int, end_ms: int) -> int:
        async with self.transaction() as tx:
            return await tx.rollup(symbol, tf, start_ms, end_ms)

    async def ping(self) -> None:
        return None

    async def close(self) -> None:
        return None
