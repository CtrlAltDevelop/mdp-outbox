"""Listing and replaying the dead-letter stream."""

from __future__ import annotations

from typing import cast

import pytest
import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from mdp import dlq
from mdp.cli import parse_args
from mdp.normalizer import Rejected, RejectReason
from mdp.sources.engine import EngineFormat
from mdp.streams import DLQ_STREAM, dead_letter, decode_trade, trades_stream
from tests.helpers import at, trade

SYMBOLS = ["BTC-USDT"]
FMT = EngineFormat()
BINANCE_FRAME = '{"data":{"e":"trade","s":"BTCUSDT","t":1,"p":"1","q":"2","T":1000,"m":true}}'


async def add(
    redis: aioredis.Redis, reason: RejectReason, payload: str, source: str = "test"
) -> None:
    fields = dead_letter(Rejected(source, reason, payload, "why"), "ingest")
    await redis.xadd(DLQ_STREAM, fields)  # type: ignore[arg-type]


async def streamed(redis: aioredis.Redis, symbol: str = "BTC-USDT") -> list[str]:
    entries = cast(
        "list[tuple[bytes, dict[bytes, bytes]]]", await redis.xrange(trades_stream(symbol))
    )
    return [getattr(decode_trade(fields), "trade_id", "?") for _, fields in entries]


async def test_list_is_newest_first_and_filters_by_reason(redis: aioredis.Redis) -> None:
    await add(redis, RejectReason.MALFORMED, "a")
    await add(redis, RejectReason.LATE, "b")
    await add(redis, RejectReason.MALFORMED, "c")

    everything = await dlq.entries(redis, limit=10)
    malformed = await dlq.entries(redis, limit=1, reason=RejectReason.MALFORMED)

    assert [e.payload for e in everything] == ["c", "b", "a"]
    assert [e.payload for e in malformed] == ["c"]


async def test_replay_moves_accepted_entries_back_to_their_stream(redis: aioredis.Redis) -> None:
    unknown = trade(at(0), trade_id=7)
    await add(redis, RejectReason.UNKNOWN_SYMBOL, unknown.model_dump_json())
    await add(redis, RejectReason.MALFORMED, BINANCE_FRAME, "binance")

    report = await dlq.replay(redis, SYMBOLS, FMT)

    assert (report.replayed, report.kept, report.late) == (2, 0, 0)
    assert await streamed(redis) == ["7", "BTCUSDT:1"]
    assert await redis.xlen(DLQ_STREAM) == 0


async def test_replay_never_touches_late_rejects(redis: aioredis.Redis) -> None:
    await add(redis, RejectReason.LATE, trade(at(0)).model_dump_json())

    report = await dlq.replay(redis, SYMBOLS, FMT)

    assert (report.replayed, report.late) == (0, 1)
    assert await streamed(redis) == []
    assert await redis.xlen(DLQ_STREAM) == 1


async def test_replay_keeps_what_is_still_refused(redis: aioredis.Redis) -> None:
    await add(redis, RejectReason.MALFORMED, "not json", "binance")
    await add(redis, RejectReason.MALFORMED, "{}", "unknown")
    await add(
        redis,
        RejectReason.UNKNOWN_SYMBOL,
        trade(at(0), symbol="DOGE-USDT").model_dump_json(),
    )

    report = await dlq.replay(redis, SYMBOLS, FMT)

    assert (report.replayed, report.kept) == (0, 3)
    assert await redis.xlen(DLQ_STREAM) == 3


async def test_a_failed_replay_keeps_the_entry(redis: aioredis.Redis) -> None:
    await add(redis, RejectReason.UNKNOWN_SYMBOL, trade(at(0)).model_dump_json())
    await redis.set(trades_stream("BTC-USDT"), "not a stream")  # XADD will fail

    with pytest.raises(ResponseError):
        await dlq.replay(redis, SYMBOLS, FMT)

    assert await redis.xlen(DLQ_STREAM) == 1


def test_dlq_subcommands_parse() -> None:
    assert parse_args(["dlq", "list", "--reason", "late", "--limit", "5"]).limit == 5
    assert parse_args(["dlq", "replay"]).action == "replay"
    with pytest.raises(SystemExit):
        parse_args(["dlq", "replay", "--reason", "late"])
