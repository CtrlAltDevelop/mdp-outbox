"""Input that used to wedge a process: refused at the gate, and never fatal."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import cast

import pytest
import redis.asyncio as aioredis

from mdp.aggregation import AggregationService
from mdp.dlq import Entry
from mdp.ingest import IngestService
from mdp.normalizer import Normalizer, Rejected, RejectReason
from mdp.sources import binance, bybit, coinbase, engine, kraken
from mdp.status import _symbol_of
from mdp.storage.timescale import TimescaleStore
from mdp.streams import DLQ_STREAM, dead_letter, trades_stream
from tests.helpers import at, trade
from tests.test_pipeline import ListSource

NESTED = "[" * 200_000
NOW = datetime(2026, 9, 24, tzinfo=UTC)


def engine_event(trade_id: str) -> str:
    return json.dumps(
        {"trade_id": trade_id, "symbol": "BTC-USDT", "price": 1, "qty": 1}
        | {"taker_side": "buy", "ts": 1_727_172_000_124}
    )


@pytest.mark.parametrize("venue", [binance, bybit, coinbase, kraken])
def test_absurdly_nested_json_is_malformed_not_fatal(venue: object) -> None:
    [event] = venue.parse_message(NESTED, {}, NOW)  # type: ignore[attr-defined]
    assert isinstance(event, Rejected)
    assert event.reason is RejectReason.MALFORMED


def test_the_engine_adapter_survives_absurd_nesting_too() -> None:
    [event] = engine.parse_message(NESTED, engine.DEFAULT_FORMAT, {})
    assert isinstance(event, Rejected)


@pytest.mark.parametrize("trade_id", ["a\x00b", "x" * 5_000])
def test_ids_postgres_cannot_store_or_index_are_refused(trade_id: str) -> None:
    # Either would fail the trade-log insert on every redelivery, for good.
    [event] = engine.parse_message(
        engine_event(trade_id), engine.DEFAULT_FORMAT, {"BTC-USDT": "BTC-USDT"}
    )
    assert isinstance(event, Rejected)
    assert event.reason is RejectReason.MALFORMED


@pytest.mark.timescale
async def test_a_poisoned_stream_entry_does_not_stall_the_aggregator(
    redis: aioredis.Redis, timescale: TimescaleStore
) -> None:
    good = trade(at(0, 1), trade_id=1)
    bad = good.model_dump(mode="json") | {"trade_id": "a\x00b"}
    stream = trades_stream("BTC-USDT")
    await redis.xadd(stream, {"data": json.dumps(bad)})
    await redis.xadd(stream, {"data": good.model_dump_json()})
    svc = AggregationService(redis, timescale, ["BTC-USDT"], idle_grace_ms=None)
    await svc.start()

    while await svc.poll():
        pass

    assert await timescale.recent_trades("BTC-USDT", 10) == [good]
    assert await redis.xlen(DLQ_STREAM) == 1


async def test_a_rejection_redis_cannot_encode_is_still_dead_lettered(
    redis: aioredis.Redis,
) -> None:
    events = [
        *engine.parse_message('{"symbol": "\\ud800"}', engine.DEFAULT_FORMAT, {}),
        *kraken.parse_message('{"channel": "trade", "data": [{"symbol": null}]}', {}),
    ]

    await IngestService(ListSource(list(events)), Normalizer(["BTC-USDT"]), redis).run()

    entries = cast("list[tuple[bytes, dict[bytes, bytes]]]", await redis.xrange(DLQ_STREAM))
    assert [fields[b"detail"] for _, fields in entries] == [b"\\ud800", b"None"]


def test_status_does_not_choke_on_a_nested_payload() -> None:
    assert _symbol_of(Entry("1-0", "malformed", "ingest", "engine", "", NESTED, ""), {}) == (
        "unknown"
    )


def test_dead_letters_keep_ordinary_text_as_it_is() -> None:
    fields = dead_letter(Rejected("engine", RejectReason.MALFORMED, '{"n": "é"}', "é"), "ingest")
    assert (fields["payload"], fields["detail"]) == ('{"n": "é"}', "é")
