"""Reading and replaying the dead-letter stream (``mdp dlq``).

Replay is at-least-once: an entry's trades are written to their stream first and
the entry is deleted only once that succeeded. A crash in between replays them
again next time, which the trade log's unique key makes harmless.

``late`` entries are never replayed: their candle has closed (ADR 0001), so
they would only be refused again. ``mdp backfill`` is how history is corrected.
"""

from __future__ import annotations

import time
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass
from typing import cast

import redis.asyncio as aioredis
from pydantic import ValidationError

from mdp.normalizer import Normalizer, RejectReason, SourceEvent
from mdp.schema import Trade
from mdp.sources import binance, bitstamp, bybit, coinbase, engine, kraken, okx
from mdp.streams import DLQ_STREAM, encode_trade, trades_stream

_PAGE = 500
_STREAM_MAXLEN = 1_000_000  # as the ingest service trims the trade streams


@dataclass(frozen=True, slots=True)
class Entry:
    id: str
    reason: str
    stage: str
    source: str
    detail: str
    payload: str
    at: str


@dataclass(frozen=True, slots=True)
class ReplayReport:
    replayed: int
    kept: int  # still refused, so still in the dead-letter stream
    late: int


def _entry(message_id: bytes, fields: dict[bytes, bytes]) -> Entry:
    def text(name: str) -> str:
        return fields.get(name.encode(), b"").decode("utf-8", errors="replace")

    return Entry(
        message_id.decode(),
        text("reason"),
        text("stage"),
        text("source"),
        text("detail"),
        text("payload"),
        text("at"),
    )


async def scan(redis: aioredis.Redis, *, newest_first: bool = False) -> AsyncIterator[Entry]:
    cursor = "+" if newest_first else "-"
    while True:
        if newest_first:
            reply = await redis.xrevrange(DLQ_STREAM, max=cursor, count=_PAGE)
        else:
            reply = await redis.xrange(DLQ_STREAM, min=cursor, count=_PAGE)
        page = cast("list[tuple[bytes, dict[bytes, bytes]]]", reply)
        if not page:
            return
        for message_id, fields in page:
            yield _entry(message_id, fields)
        cursor = "(" + page[-1][0].decode()


async def entries(
    redis: aioredis.Redis, *, limit: int, reason: RejectReason | None = None
) -> list[Entry]:
    """The newest ``limit`` entries, optionally of one reason."""
    found: list[Entry] = []
    async for entry in scan(redis, newest_first=True):
        if len(found) >= limit:
            break
        if reason is None or entry.reason == reason.value:
            found.append(entry)
    return found


async def purge(
    redis: aioredis.Redis,
    *,
    reason: RejectReason | None = None,
    older_than_ms: int | None = None,
    now_ms: int | None = None,
) -> int:
    """Delete entries of a reason, older than an age, or both; return how many.

    Age is taken from the entry's stream id: when it was dead-lettered.
    """
    if reason is None and older_than_ms is None:
        raise ValueError("purge needs a reason or an age")
    if older_than_ms is not None and older_than_ms <= 0:
        raise ValueError("the age must be positive")
    now = time.time_ns() // 1_000_000 if now_ms is None else now_ms
    cutoff = None if older_than_ms is None else now - older_than_ms
    doomed: list[str] = []
    removed = 0
    async for entry in scan(redis):
        if cutoff is not None and int(entry.id.split("-")[0]) >= cutoff:
            break  # ids ascend: everything after is newer
        if reason is None or entry.reason == reason.value:
            doomed.append(entry.id)
        if len(doomed) >= _PAGE:
            removed += await redis.xdel(DLQ_STREAM, *doomed)
            doomed = []
    if doomed:
        removed += await redis.xdel(DLQ_STREAM, *doomed)
    return removed


def decode(  # noqa: PLR0911 - one return per source
    source: str, payload: str, symbols: Sequence[str], fmt: engine.EngineFormat
) -> list[SourceEvent]:
    """Read a dead-lettered payload again: a normalized trade, or the source's raw frame."""
    try:
        return [Trade.model_validate_json(payload)]
    except ValidationError:
        pass
    match source:
        case "binance":
            return binance.parse_message(payload, {binance.venue_symbol(s): s for s in symbols})
        case "bybit":
            return bybit.parse_message(payload, {bybit.venue_symbol(s): s for s in symbols})
        case "kraken":
            return kraken.parse_message(payload, {kraken.venue_symbol(s): s for s in symbols})
        case "okx":
            return okx.parse_message(payload, symbols)
        case "bitstamp":
            return bitstamp.parse_message(payload, {bitstamp.venue_symbol(s): s for s in symbols})
        case "coinbase":
            return coinbase.parse_message(payload, {s: s for s in symbols})
        case "engine":
            return engine.parse_message(payload, fmt, engine.symbol_lookup(symbols))
        case _:
            return []


async def replay(
    redis: aioredis.Redis,
    symbols: Sequence[str],
    fmt: engine.EngineFormat,
    *,
    reason: RejectReason | None = None,
    aliases: Mapping[str, str] | None = None,
) -> ReplayReport:
    """Send what is accepted now (a fixed parser, a newly served symbol) back to its stream."""
    replayed = kept = late = 0
    theirs = [(aliases or {}).get(s, s) for s in symbols]
    async for entry in scan(redis):
        if entry.reason == RejectReason.LATE.value:
            late += 1
            continue
        if reason is not None and entry.reason != reason.value:
            continue
        events = decode(entry.source, entry.payload, theirs, fmt)
        trades = [e for e in events if isinstance(e, Trade)]
        normalizer = Normalizer(symbols, aliases=aliases)
        admitted = [normalizer.admit(t) for t in trades]
        # All or nothing per entry: a frame with one bad item stays whole.
        if (
            not trades
            or len(trades) != len(events)
            or any(a is not None and not isinstance(a, Trade) for a in admitted)
        ):
            kept += 1
            continue
        pipe = redis.pipeline(transaction=False)
        for trade in (a for a in admitted if isinstance(a, Trade)):
            pipe.xadd(
                trades_stream(trade.symbol),
                encode_trade(trade),  # type: ignore[arg-type]
                maxlen=_STREAM_MAXLEN,
                approximate=True,
            )
        await pipe.execute()  # raises on any failure, leaving the entry in place
        await redis.xdel(DLQ_STREAM, entry.id)
        replayed += 1
    return ReplayReport(replayed, kept, late)
