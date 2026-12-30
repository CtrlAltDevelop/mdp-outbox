"""The TimescaleDB store, on psycopg 3 and a connection pool.

Batches are written with ``unnest`` over typed arrays: one statement and one
round trip per batch whatever its size, rather than one per row.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import timedelta
from importlib.resources import files
from typing import Any

from psycopg import AsyncConnection
from psycopg.rows import TupleRow
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from mdp.schema import Bar, Candle, Trade
from mdp.storage import DayStats, PriceLevel, TradeFilter, price_levels
from mdp.timeframes import BASE_TIMEFRAME, Timeframe, from_ms, to_ms

_INSERT_TRADES = """
INSERT INTO trades (ts, source, trade_id, symbol, price, qty, side, ts_ingested)
SELECT * FROM unnest(
    %s::timestamptz[], %s::text[], %s::text[], %s::text[],
    %s::numeric[], %s::numeric[], %s::text[], %s::timestamptz[]
)
ON CONFLICT DO NOTHING
RETURNING source, symbol, trade_id
"""

# The WHERE clause keeps a closed candle closed: only another closed snapshot
# (a repair, a backfill) may overwrite it, never a stale open one.
_UPSERT_CANDLES = """
INSERT INTO candles
    (symbol, tf, bucket, open, high, low, close, volume, quote_volume, buy_volume, trades,
     closed)
SELECT * FROM unnest(
    %s::text[], %s::text[], %s::timestamptz[], %s::numeric[], %s::numeric[],
    %s::numeric[], %s::numeric[], %s::numeric[], %s::numeric[], %s::numeric[],
    %s::bigint[], %s::boolean[]
)
ON CONFLICT (symbol, tf, bucket) DO UPDATE SET
    open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close,
    volume = EXCLUDED.volume, quote_volume = EXCLUDED.quote_volume,
    buy_volume = EXCLUDED.buy_volume, trades = EXCLUDED.trades, closed = EXCLUDED.closed,
    updated_at = now()
WHERE NOT candles.closed OR EXCLUDED.closed
"""

_SAVE_STATES = """
INSERT INTO aggregator_state (symbol, state)
SELECT * FROM unnest(%s::text[], %s::jsonb[])
ON CONFLICT (symbol) DO UPDATE SET state = EXCLUDED.state, updated_at = now()
"""

_DAY_STATS = """
SELECT symbol, max(bucket), first(open, bucket), last(close, bucket), max(high), min(low),
       sum(volume), sum(quote_volume)
FROM candles
WHERE symbol = ANY(%s) AND tf = '1m' AND bucket >= %s AND bucket < %s
GROUP BY symbol
"""

_SELECT_LOGGED = """
SELECT source, symbol, trade_id FROM trades
WHERE (source, symbol, trade_id, ts) IN (
    SELECT * FROM unnest(%s::text[], %s::text[], %s::text[], %s::timestamptz[])
)
"""

# Sorted by the caller, so two holders take them in the same order.
_LOCK_SYMBOL = "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))"

_SELECT_CANDLES = """
SELECT symbol, tf, bucket, open, high, low, close, volume, quote_volume, buy_volume, trades,
       closed
FROM candles
WHERE symbol = %s AND tf = %s AND bucket >= %s AND bucket < %s
ORDER BY bucket
LIMIT %s
"""

_SELECT_CLOSED = _SELECT_CANDLES.replace("ORDER BY", "  AND closed\nORDER BY")
_NEWEST_CANDLES = _SELECT_CANDLES.replace("ORDER BY bucket", "ORDER BY bucket DESC")
_NEWEST_CLOSED = _SELECT_CLOSED.replace("ORDER BY bucket", "ORDER BY bucket DESC")

_LATEST_OF_EACH = """
SELECT c.* FROM unnest(%s::text[]) AS s(symbol)
CROSS JOIN LATERAL (
    SELECT symbol, tf, bucket, open, high, low, close, volume, quote_volume, buy_volume, trades,
           closed
    FROM candles WHERE symbol = s.symbol AND tf = %s ORDER BY bucket DESC LIMIT 1
) c
"""

_RESAMPLE = """
SELECT symbol, tf, time_bucket(%(width)s, bucket, %(origin)s::timestamptz) AS b,
       first(open, bucket), max(high), min(low), last(close, bucket),
       sum(volume), sum(quote_volume),
       CASE WHEN count(buy_volume) = count(*) THEN sum(buy_volume) END, sum(trades),
       bool_and(closed)
FROM candles
WHERE symbol = %(symbol)s AND tf = %(tf)s AND bucket >= %(start)s AND bucket < %(end)s
GROUP BY symbol, tf, b
ORDER BY b
"""

# `after` repeats its timestamp as a plain bound, which the index can use.
_SELECT_TRADES = """
SELECT ts, source, trade_id, symbol, price, qty, side, ts_ingested FROM trades
WHERE symbol = %(symbol)s
  AND ts >= coalesce(%(start)s::timestamptz, '-infinity')
  AND ts < coalesce(%(end)s::timestamptz, 'infinity')
  AND ts >= coalesce(%(after_ts)s::timestamptz, '-infinity')
  AND (%(after_ts)s::timestamptz IS NULL
       OR (ts, length(trade_id), trade_id COLLATE "C", source COLLATE "C")
          > (%(after_ts)s::timestamptz, length(%(after_id)s::text), %(after_id)s::text,
             %(after_source)s::text))
  AND (%(side)s::text IS NULL OR side = %(side)s::text)
  AND (%(min_notional)s::numeric IS NULL OR price * qty >= %(min_notional)s::numeric)
ORDER BY ts, length(trade_id), trade_id COLLATE "C", source COLLATE "C"
LIMIT %(limit)s
"""
_NEWEST_TRADES = _SELECT_TRADES.replace(
    'ORDER BY ts, length(trade_id), trade_id COLLATE "C", source COLLATE "C"',
    'ORDER BY ts DESC, length(trade_id) DESC, trade_id COLLATE "C" DESC, source COLLATE "C" DESC',
)

# width_bucket puts the highest price in a step of its own, and refuses equal bounds.
_VOLUME_PROFILE = """
WITH t AS MATERIALIZED (
    SELECT price, qty, side FROM trades
    WHERE symbol = %(symbol)s AND ts >= %(start)s AND ts < %(end)s
), b AS (SELECT min(price) AS low, max(price) AS high FROM t)
SELECT b.low, b.high,
       CASE WHEN b.low = b.high THEN 0
            ELSE least(width_bucket(price, b.low, b.high, %(bins)s), %(bins)s) - 1 END AS step,
       sum(qty), coalesce(sum(qty) FILTER (WHERE side = 'buy'), 0), count(*)
FROM t CROSS JOIN b
GROUP BY b.low, b.high, step
"""

_SELECT_LATEST = """
SELECT symbol, tf, bucket, open, high, low, close, volume, quote_volume, buy_volume, trades,
       closed
FROM candles
WHERE symbol = %s AND tf = %s AND bucket < coalesce(%s::timestamptz, 'infinity')
ORDER BY bucket DESC
LIMIT 1
"""

# Only minutes after the first candle in the window count: before it the
# symbol may simply not have been listed or ingested yet.
_MISSING_MINUTES = """
WITH first AS (
    SELECT min(bucket) AS b FROM candles
    WHERE symbol = %(symbol)s AND tf = '1m' AND bucket >= %(start)s AND bucket < %(end)s
)
SELECT g FROM first, generate_series(first.b, %(end)s - interval '1 minute', interval '1 minute') g
WHERE NOT EXISTS (
    SELECT 1 FROM candles c WHERE c.symbol = %(symbol)s AND c.tf = '1m' AND c.bucket = g
)
ORDER BY g
"""

# `first` and `last` are Timescale aggregates: the value at the earliest and
# latest bucket, which is exactly a candle's open and close.
_ROLLUP = """
INSERT INTO candles
    (symbol, tf, bucket, open, high, low, close, volume, quote_volume, buy_volume, trades,
     closed)
SELECT symbol, %(tf)s, time_bucket(%(width)s, bucket) AS b,
       first(open, bucket), max(high), min(low), last(close, bucket),
       sum(volume), sum(quote_volume),
       CASE WHEN count(buy_volume) = count(*) THEN sum(buy_volume) END, sum(trades), true
FROM candles
WHERE symbol = %(symbol)s AND tf = '1m' AND bucket >= %(start)s AND bucket < %(end)s
GROUP BY symbol, b
ON CONFLICT (symbol, tf, bucket) DO UPDATE SET
    open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close,
    volume = EXCLUDED.volume, quote_volume = EXCLUDED.quote_volume,
    buy_volume = EXCLUDED.buy_volume, trades = EXCLUDED.trades, closed = true, updated_at = now()
"""

# The same roll-up for a list of single buckets, only read. The two constant bounds
# let the planner skip every chunk outside them.
_FROM_MINUTES = """
SELECT w.symbol, w.tf, w.start, m.* FROM unnest(
    %(symbols)s::text[], %(tfs)s::text[], %(starts)s::timestamptz[], %(ends)s::timestamptz[]
) AS w(symbol, tf, start, stop)
CROSS JOIN LATERAL (
    SELECT first(open, bucket) AS open, max(high), min(low), last(close, bucket),
           sum(volume), sum(quote_volume),
           CASE WHEN count(buy_volume) = count(*) THEN sum(buy_volume) END, sum(trades), true
    FROM candles
    WHERE symbol = w.symbol AND tf = '1m' AND bucket >= w.start AND bucket < w.stop
      AND bucket >= %(first)s AND bucket < %(last)s
) m
WHERE m.open IS NOT NULL
"""

# `ordinality` keeps the ids in the order given.
_ADD_EVENTS = """
INSERT INTO candle_events (symbol, payload)
SELECT symbol, payload FROM unnest(%s::text[], %s::text[]) WITH ORDINALITY AS e(symbol, payload, n)
ORDER BY n
"""
_PENDING_EVENTS = """
SELECT id, payload FROM candle_events WHERE symbol = ANY(%s) ORDER BY id LIMIT %s
"""

_SELECT_STATES = "SELECT symbol, state FROM aggregator_state WHERE symbol = ANY(%s)"


def schema_sql() -> str:
    return files("mdp.storage").joinpath("schema.sql").read_text(encoding="utf-8")


async def migrate(
    database_url: str, *, trade_days: int | None = None, candle_days: int | None = None
) -> None:
    """Create or update the schema, and set how long rows are kept.

    ``None`` leaves a retention policy as it is; 0 keeps the rows for good.
    """
    async with await AsyncConnection.connect(database_url, autocommit=True) as conn:
        # Bytes, because a script read from a file is not a LiteralString, and
        # psycopg only accepts plain `str` queries that are.
        await conn.execute(schema_sql().encode())
        async with conn.transaction():
            for table, days in (("trades", trade_days), ("candles", candle_days)):
                if days is None:
                    continue
                await conn.execute("SELECT remove_retention_policy(%s, if_exists => true)", [table])
                if days:
                    keep = timedelta(days=days)
                    await conn.execute("SELECT add_retention_policy(%s, %s)", (table, keep))


class _TimescaleTransaction:
    def __init__(self, conn: AsyncConnection[TupleRow]) -> None:
        self._conn = conn

    async def insert_trades(self, trades: Sequence[Trade]) -> list[Trade]:
        if not trades:
            return []
        cur = await self._conn.execute(
            _INSERT_TRADES,
            (
                [t.ts_exchange for t in trades],
                [t.source for t in trades],
                [t.trade_id for t in trades],
                [t.symbol for t in trades],
                [t.price for t in trades],
                [t.qty for t in trades],
                [t.side.value for t in trades],
                [t.ts_ingested for t in trades],
            ),
        )
        inserted = {(row[0], row[1], row[2]) for row in await cur.fetchall()}
        fresh: list[Trade] = []
        for trade in trades:
            if trade.key in inserted:
                inserted.discard(trade.key)  # a second copy in the same batch is a duplicate
                fresh.append(trade)
        return fresh

    async def logged(self, trades: Sequence[Trade]) -> set[tuple[str, str, str]]:
        cur = await self._conn.execute(
            _SELECT_LOGGED,
            (
                [t.source for t in trades],
                [t.symbol for t in trades],
                [t.trade_id for t in trades],
                [t.ts_exchange for t in trades],
            ),
        )
        return {(row[0], row[1], row[2]) for row in await cur.fetchall()}

    async def lock_symbols(self, symbols: Sequence[str]) -> None:
        for symbol in sorted(symbols):
            await self._conn.execute(_LOCK_SYMBOL, (symbol,))

    async def load_states(self, symbols: Sequence[str]) -> dict[str, dict[str, Any]]:
        cur = await self._conn.execute(_SELECT_STATES, (list(symbols),))
        return {row[0]: row[1] for row in await cur.fetchall()}

    async def from_minutes(self, candles: Sequence[Candle]) -> list[Candle]:
        if not candles:
            return []
        cur = await self._conn.execute(
            _FROM_MINUTES,
            {
                "symbols": [c.symbol for c in candles],
                "tfs": [c.tf.value for c in candles],
                "starts": [from_ms(c.time) for c in candles],
                "ends": [from_ms(c.time + c.tf.ms) for c in candles],
                "first": from_ms(min(c.time for c in candles)),
                "last": from_ms(max(c.time + c.tf.ms for c in candles)),
            },
        )
        return [_candle(row) for row in await cur.fetchall()]

    async def rollup(self, symbol: str, tf: Timeframe, start_ms: int, end_ms: int) -> int:
        if tf is BASE_TIMEFRAME:
            raise ValueError("1m candles are the input of a rollup, not its output")
        cur = await self._conn.execute(
            _ROLLUP,
            {
                "tf": tf.value,
                "width": tf.interval,
                "symbol": symbol,
                "start": from_ms(tf.floor(start_ms)),
                "end": from_ms(tf.floor(end_ms)),
            },
        )
        return cur.rowcount

    async def upsert_candles(self, candles: Sequence[Candle]) -> None:
        if not candles:
            return
        await self._conn.execute(
            _UPSERT_CANDLES,
            (
                [c.symbol for c in candles],
                [c.tf.value for c in candles],
                [from_ms(c.time) for c in candles],
                [c.open for c in candles],
                [c.high for c in candles],
                [c.low for c in candles],
                [c.close for c in candles],
                [c.volume for c in candles],
                [c.quote_volume for c in candles],
                [c.buy_volume for c in candles],
                [c.trades for c in candles],
                [c.closed for c in candles],
            ),
        )

    async def save_states(self, states: Mapping[str, dict[str, Any]]) -> None:
        if not states:
            return
        # In symbol order, so two writers lock the rows in the same order.
        symbols = sorted(states)
        await self._conn.execute(_SAVE_STATES, (symbols, [Jsonb(states[s]) for s in symbols]))

    async def add_events(self, candles: Sequence[Candle]) -> None:
        if candles:
            await self._conn.execute(
                _ADD_EVENTS, ([c.symbol for c in candles], [c.model_dump_json() for c in candles])
            )


def _fields(row: tuple[Any, ...]) -> dict[str, Any]:
    symbol, tf, bucket, o, h, lo, c, volume, quote_volume, buy_volume, trades, closed = row
    return {
        "symbol": symbol,
        "tf": Timeframe(tf),
        "time": to_ms(bucket),
        "open": o,
        "high": h,
        "low": lo,
        "close": c,
        "volume": volume,
        "quote_volume": quote_volume,
        "buy_volume": buy_volume,
        "trades": trades,
        "closed": closed,
    }


def _candle(row: tuple[Any, ...]) -> Candle:
    return Candle(**_fields(row))


def _trade(row: tuple[Any, ...]) -> Trade:
    ts, source, trade_id, symbol, price, qty, side, ingested = row
    return Trade(
        ts_exchange=ts,
        source=source,
        trade_id=trade_id,
        symbol=symbol,
        price=price,
        qty=qty,
        side=side,
        ts_ingested=ingested,
    )


class TimescaleStore:
    def __init__(self, pool: AsyncConnectionPool[AsyncConnection[TupleRow]]) -> None:
        self._pool = pool

    @classmethod
    async def connect(cls, database_url: str, *, max_size: int = 10) -> TimescaleStore:
        pool = AsyncConnectionPool(database_url, min_size=1, max_size=max_size, open=False)
        await pool.open(wait=True)
        return cls(pool)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[_TimescaleTransaction]:
        async with self._pool.connection() as conn, conn.transaction():
            yield _TimescaleTransaction(conn)

    async def load_states(self, symbols: Sequence[str]) -> dict[str, dict[str, Any]]:
        async with self._pool.connection() as conn:
            return await _TimescaleTransaction(conn).load_states(symbols)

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
        if newest_first:
            query = _NEWEST_CLOSED if closed_only else _NEWEST_CANDLES
        else:
            query = _SELECT_CLOSED if closed_only else _SELECT_CANDLES
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                query, (symbol, tf.value, from_ms(start_ms), from_ms(end_ms), limit)
            )
            return [_candle(row) for row in await cur.fetchall()]

    async def latest_candles(self, symbols: Sequence[str], tf: Timeframe) -> dict[str, Candle]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(_LATEST_OF_EACH, (list(symbols), tf.value))
            return {row[0]: _candle(row) for row in await cur.fetchall()}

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
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                _RESAMPLE,
                {
                    "symbol": symbol,
                    "tf": tf.value,
                    "width": timedelta(milliseconds=width_ms),
                    "origin": from_ms(origin_ms),
                    "start": from_ms(start_ms),
                    "end": from_ms(end_ms),
                },
            )
            return [Bar.model_validate(_fields(row)) for row in await cur.fetchall()]

    async def recent_trades(self, symbol: str, limit: int) -> list[Trade]:
        return await self.get_trades(symbol, TradeFilter(), limit, newest=True)

    async def get_trades(
        self, symbol: str, where: TradeFilter, limit: int, *, newest: bool = False
    ) -> list[Trade]:
        after_ts, after_id, after_source = where.after or (None, None, None)
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                _NEWEST_TRADES if newest else _SELECT_TRADES,
                {
                    "symbol": symbol,
                    "start": None if where.start_ms is None else from_ms(where.start_ms),
                    "end": None if where.end_ms is None else from_ms(where.end_ms),
                    "after_ts": after_ts,
                    "after_id": after_id,
                    "after_source": after_source,
                    "side": where.side and where.side.value,
                    "min_notional": where.min_notional,
                    "limit": limit,
                },
            )
            rows = [_trade(row) for row in await cur.fetchall()]
        return rows[::-1] if newest else rows

    async def volume_profile(
        self, symbol: str, start_ms: int, end_ms: int, bins: int
    ) -> list[PriceLevel]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                _VOLUME_PROFILE,
                {
                    "symbol": symbol,
                    "start": from_ms(start_ms),
                    "end": from_ms(end_ms),
                    "bins": bins,
                },
            )
            rows = await cur.fetchall()
        if not rows:
            return []
        low, high = rows[0][:2]
        return price_levels(low, high, bins, {row[2]: (row[3], row[4], row[5]) for row in rows})

    async def day_stats(
        self, symbols: Sequence[str], start_ms: int, end_ms: int
    ) -> dict[str, DayStats]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                _DAY_STATS, (list(symbols), from_ms(start_ms), from_ms(end_ms))
            )
            return {row[0]: DayStats(to_ms(row[1]), *row[2:]) for row in await cur.fetchall()}

    async def latest_candle(
        self, symbol: str, tf: Timeframe, before_ms: int | None = None
    ) -> Candle | None:
        before = None if before_ms is None else from_ms(before_ms)
        async with self._pool.connection() as conn:
            cur = await conn.execute(_SELECT_LATEST, (symbol, tf.value, before))
            row = await cur.fetchone()
            return None if row is None else _candle(row)

    async def missing_minutes(self, symbol: str, start_ms: int, end_ms: int) -> list[int]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                _MISSING_MINUTES,
                {"symbol": symbol, "start": from_ms(start_ms), "end": from_ms(end_ms)},
            )
            return [to_ms(row[0]) for row in await cur.fetchall()]

    async def rollup(self, symbol: str, tf: Timeframe, start_ms: int, end_ms: int) -> int:
        async with self.transaction() as tx:
            return await tx.rollup(symbol, tf, start_ms, end_ms)

    async def pending_events(self, symbols: Sequence[str], limit: int) -> list[tuple[int, str]]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(_PENDING_EVENTS, (list(symbols), limit))
            return [(row[0], row[1]) for row in await cur.fetchall()]

    async def delete_events(self, ids: Sequence[int]) -> None:
        async with self._pool.connection() as conn:
            await conn.execute("DELETE FROM candle_events WHERE id = ANY(%s)", (list(ids),))

    async def ping(self) -> None:
        async with self._pool.connection() as conn:
            await conn.execute("SELECT 1")

    async def close(self) -> None:
        await self._pool.close()
