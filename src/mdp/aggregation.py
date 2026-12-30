"""The aggregation service: Redis stream in, candles out.

Per batch read from the consumer group:

1. decode, and let the aggregator split late trades from on-time ones;
2. in **one database transaction**: log the on-time trades (the log reports
   which are new), fold only the new ones into the candles, write the changed
   candles and the aggregator's checkpoint;
3. dead-letter the refused messages, publish the candles, acknowledge the batch.

A crash before step 2 commits rolls everything back and leaves the batch
pending, so it is read again. A crash after the commit but before the
acknowledgement redelivers a batch whose trades are already logged: the insert
reports none of them as new, and nothing is counted twice. Restart state comes
from the checkpoint committed with the candles, so it always matches them.

One consumer owns a symbol at a time — the consumer group is used for durable
offsets and redelivery, not to spread one symbol's trades across workers,
which would split its candles. See ADR 0003.
"""

from __future__ import annotations

import logging
import time
from collections import Counter
from collections.abc import Callable, Sequence
from typing import Any, cast

import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from mdp.aggregator import Aggregator
from mdp.metrics import (
    BATCH_SECONDS,
    CANDLES_WRITTEN,
    DEAD_LETTERS,
    DUPLICATES,
    STREAM_LAG,
    STREAM_PENDING,
    TRADE_LAG_SECONDS,
    TRADES_AGGREGATED,
    WATERMARK_DELAY,
)
from mdp.normalizer import Rejected, RejectReason
from mdp.schema import Candle, Trade
from mdp.storage import Store, StoreTransaction
from mdp.streams import (
    CANDLES_STREAM,
    DLQ_STREAM,
    candle_channel,
    dead_letter,
    decode_trade,
    trade_channel,
    trades_stream,
)
from mdp.timeframes import BASE_TIMEFRAME, from_ms

log = logging.getLogger(__name__)

_EVENT_BATCH = 1_000
_EVENTS_MAXLEN = 100_000

type Entry = tuple[bytes, bytes, dict[bytes, bytes]]  # (stream, message id, fields)


def _text(value: bytes | str) -> str:
    return value.decode() if isinstance(value, bytes) else value


def _wall_clock_ms() -> int:
    return time.time_ns() // 1_000_000


class AggregationService:
    def __init__(
        self,
        redis: aioredis.Redis,
        store: Store,
        symbols: Sequence[str],
        *,
        group: str = "aggregator",
        consumer: str = "aggregator-1",
        allowed_lateness_ms: int = 5_000,
        idle_grace_ms: int | None = 2_000,
        batch_size: int = 1_000,
        dlq_maxlen: int = 100_000,
        clock_ms: Callable[[], int] = _wall_clock_ms,
        candle_events: bool = False,
    ) -> None:
        """``candle_events`` also sends closed candles to the ``mdp:candles`` stream."""
        self._redis = redis
        self._store = store
        self._symbols = list(symbols)
        self._streams = [trades_stream(s) for s in self._symbols]
        self._group = group
        self._consumer = consumer
        self._idle_grace_ms = idle_grace_ms
        self._batch_size = batch_size
        self._dlq_maxlen = dlq_maxlen
        self._clock_ms = clock_ms
        self._aggregator = Aggregator(allowed_lateness_ms=allowed_lateness_ms)
        self._candle_events = candle_events
        self._pending_drained = False
        self._caught_up = True  # `poll` knows better

    async def start(self) -> None:
        """Create the groups, restore the checkpoint, and take over orphaned messages."""
        for stream in self._streams:
            try:
                # From "0", not "$": a new group first works through whatever
                # the ingester wrote before it existed. The trade log makes
                # re-reading already-counted trades harmless.
                await self._redis.xgroup_create(stream, self._group, id="0", mkstream=True)
            except ResponseError as exc:
                if "BUSYGROUP" not in str(exc):
                    raise
            await self._claim_orphans(stream)
        for symbol, state in (await self._store.load_states(self._symbols)).items():
            self._aggregator.restore_state(symbol, state)
            await self._seed_new_timeframes(symbol)
            log.info("resumed %s at watermark %s", symbol, from_ms(state["watermark"]))
        if self._candle_events:
            await self._relay_events()  # what a previous process committed but did not send

    async def _seed_new_timeframes(self, symbol: str) -> None:
        # Without this, the candle open during an upgrade would hold only the
        # trades after the restart.
        for tf, start in self._aggregator.unbuilt(symbol):
            minutes = await self._store.get_candles(
                symbol, BASE_TIMEFRAME, start, start + tf.ms, tf.ms // BASE_TIMEFRAME.ms
            )
            if minutes:
                self._aggregator.seed(symbol, tf, minutes)

    async def _claim_orphans(self, stream: str) -> None:
        # Messages delivered to a consumer that died (say, one renamed on
        # redeploy) sit in its pending list forever unless someone claims them.
        # This service owns the symbol outright, so it claims them all.
        # (Not JUSTID: redis-py drops the cursor from that form of the reply.)
        cursor: Any = "0-0"
        while True:
            reply = await self._redis.xautoclaim(
                stream, self._group, self._consumer, min_idle_time=0, start_id=cursor, count=1000
            )
            cursor = reply[0]
            if cursor in (b"0-0", "0-0"):
                return

    async def run(self, block_ms: int = 1_000, probe_every_s: float = 5.0) -> None:
        await self.start()
        next_probe = 0.0
        while True:
            await self.poll(block_ms)
            if time.monotonic() >= next_probe:
                await self.probe_lag()
                next_probe = time.monotonic() + probe_every_s

    async def probe_lag(self) -> None:
        """Export how far the group trails each stream, and the watermarks."""
        now = self._clock_ms()
        for symbol, stream in zip(self._symbols, self._streams, strict=True):
            for info in await self._redis.xinfo_groups(stream):
                if _text(info["name"]) == self._group:
                    # "lag" is Redis 7+, and null while it cannot be computed cheaply.
                    STREAM_LAG.labels(symbol).set(info.get("lag") or 0)
                    STREAM_PENDING.labels(symbol).set(info["pending"])
            watermark = self._aggregator.watermark(symbol)
            if watermark is not None:
                WATERMARK_DELAY.labels(symbol).set((now - watermark) / 1000)

    async def poll(self, block_ms: int | None = None) -> int:
        """Read and process one batch; return how many messages it held.

        Pending messages (delivered before a crash, never acknowledged) are
        worked through first, then new ones. An empty read still runs a batch:
        it is the wall-clock tick that closes candles in a quiet market. The
        clock stays out of it while there is a backlog, which it would judge late.
        """
        self._caught_up = False
        if not self._pending_drained:
            entries = await self._read("0", block_ms=None)
            if not entries:
                self._pending_drained = True
        if self._pending_drained:
            entries = await self._read(">", block_ms)
            # shortcut: one saturated stream holds back the idle close for every
            # symbol; track it per symbol if that delay ever shows.
            per_stream = Counter(stream for stream, _, _ in entries)
            self._caught_up = max(per_stream.values(), default=0) < self._batch_size
        await self.process(entries)
        return len(entries)

    async def _read(self, cursor: str, block_ms: int | None) -> list[Entry]:
        reply = cast(
            "list[tuple[bytes, list[tuple[bytes, dict[bytes, bytes] | None]]]] | None",
            await self._redis.xreadgroup(
                self._group,
                self._consumer,
                dict.fromkeys(self._streams, cursor),
                count=self._batch_size,
                block=block_ms,
            ),
        )
        return [
            # A pending entry whose message has since been trimmed comes back
            # with no fields. It is kept so that it still gets acknowledged.
            (stream, message_id, fields or {})
            for stream, messages in reply or []
            for message_id, fields in messages
        ]

    async def process(self, entries: Sequence[Entry]) -> list[Candle]:
        with BATCH_SECONDS.time():
            return await self._process(entries)

    async def _process(self, entries: Sequence[Entry]) -> list[Candle]:
        trades: list[Trade] = []
        rejected: list[Rejected] = []
        for _, _, fields in entries:
            if not fields:
                continue
            decoded = decode_trade(fields)
            if isinstance(decoded, Trade):
                trades.append(decoded)
            else:
                rejected.append(decoded)

        on_time, late = self._aggregator.observe(trades)
        touched = {t.symbol for t in trades}
        fresh: list[Trade] = []
        # With nothing to log, only open a transaction if the clock closed something.
        candles = [] if on_time else self._close()
        if on_time or touched or candles:
            async with self._store.transaction() as tx:
                if on_time:
                    fresh = await tx.insert_trades(on_time)
                    self._aggregator.apply(fresh)
                    candles = self._close()
                if late:
                    # A batch redelivered after its commit is behind the restored
                    # watermark, but its trades are counted already: not late.
                    counted = await tx.logged(late)
                    DUPLICATES.labels("aggregate").inc(sum(t.key in counted for t in late))
                    late = [t for t in late if t.key not in counted]
                candles = await self._checkpoint(tx, candles, touched)
                closed = [c for c in candles if c.closed] if self._candle_events else []
                await tx.add_events(closed)

        rejected.extend(self._late(trade) for trade in late)
        await self._finish(entries, candles, rejected, fresh)
        if self._candle_events and any(c.closed for c in candles):
            await self._relay_events()
        self._record(on_time, fresh, candles, rejected)
        return candles

    async def _relay_events(self) -> None:
        """Move queued candles into the stream: at least once, since only then are they deleted."""
        while events := await self._store.pending_events(self._symbols, _EVENT_BATCH):
            pipe = self._redis.pipeline(transaction=False)
            for _, payload in events:
                pipe.xadd(
                    CANDLES_STREAM, {"data": payload}, maxlen=_EVENTS_MAXLEN, approximate=True
                )
            await pipe.execute()
            await self._store.delete_events([i for i, _ in events])

    def _record(
        self,
        on_time: Sequence[Trade],
        fresh: Sequence[Trade],
        candles: Sequence[Candle],
        rejected: Sequence[Rejected],
    ) -> None:
        DUPLICATES.labels("aggregate").inc(len(on_time) - len(fresh))
        for item in rejected:
            DEAD_LETTERS.labels("aggregate", item.reason.value).inc()
        for candle in candles:
            CANDLES_WRITTEN.labels(candle.tf.value, "closed" if candle.closed else "open").inc()
        published = self._clock_ms()
        for symbol, count in Counter(t.symbol for t in fresh).items():
            TRADES_AGGREGATED.labels(symbol).inc(count)
        for trade in fresh:
            TRADE_LAG_SECONDS.observe((published - trade.ts_ms) / 1000)

    def _close(self) -> list[Candle]:
        if self._caught_up and self._idle_grace_ms is not None:
            self._aggregator.advance(self._clock_ms(), self._idle_grace_ms)
        return self._aggregator.flush()

    async def _checkpoint(
        self, tx: StoreTransaction, candles: Sequence[Candle], touched: set[str]
    ) -> list[Candle]:
        """Write the candles and checkpoints; return the candles as written."""
        higher = [c for c in candles if c.closed and c.tf is not BASE_TIMEFRAME]
        if higher:
            await tx.lock_symbols(list({c.symbol for c in higher}))
        await tx.upsert_candles(candles)
        candles = await self._include_repairs(tx, candles)
        states = {
            symbol: state
            for symbol in touched | {c.symbol for c in candles}
            if (state := self._aggregator.export_state(symbol)) is not None
        }
        await tx.save_states(states)
        return list(candles)

    async def _include_repairs(
        self, tx: StoreTransaction, candles: Sequence[Candle]
    ) -> list[Candle]:
        """Rebuild each closing higher candle from its 1m rows, and write what changed.

        A builder holds only what came down the stream; repair and backfill
        write minutes it never saw (ADR 0004).
        """
        higher = [c for c in candles if c.closed and c.tf is not BASE_TIMEFRAME]
        rebuilt = {c.key: c for c in await tx.from_minutes(higher)}
        await tx.upsert_candles([rebuilt[c.key] for c in higher if rebuilt.get(c.key, c) != c])
        return [rebuilt.get(c.key, c) for c in candles]

    def _late(self, trade: Trade) -> Rejected:
        watermark = self._aggregator.watermark(trade.symbol)
        detail = f"watermark {from_ms(watermark).isoformat()}" if watermark is not None else ""
        return Rejected(trade.source, RejectReason.LATE, trade.model_dump_json(), detail)

    async def _finish(
        self,
        entries: Sequence[Entry],
        candles: Sequence[Candle],
        rejected: Sequence[Rejected],
        fresh: Sequence[Trade],
    ) -> None:
        """Dead-letter, publish and acknowledge in one round trip, after the commit."""
        if not entries and not candles:
            return
        pipe = self._redis.pipeline(transaction=False)
        for item in rejected:
            pipe.xadd(
                DLQ_STREAM,
                dead_letter(item, "aggregate"),  # type: ignore[arg-type]
                maxlen=self._dlq_maxlen,
                approximate=True,
            )
        for candle in candles:
            pipe.publish(candle_channel(candle.symbol, candle.tf), candle.model_dump_json())
        # One frame per symbol and batch, so a burst cannot overflow a client's queue.
        trades: dict[str, list[str]] = {}
        for trade in fresh:
            trades.setdefault(trade.symbol, []).append(trade.model_dump_json())
        for symbol, items in trades.items():
            pipe.publish(trade_channel(symbol), f"[{','.join(items)}]")
        by_stream: dict[bytes, list[bytes]] = {}
        for stream, message_id, _ in entries:
            by_stream.setdefault(stream, []).append(message_id)
        for stream, ids in by_stream.items():
            pipe.xack(stream, self._group, *ids)
        await pipe.execute()
