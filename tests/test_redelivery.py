"""Trade identity, redelivery after a commit, repaired minutes and hostile input."""

from __future__ import annotations

from decimal import Decimal

import pytest
import redis.asyncio as aioredis
from fastapi import HTTPException

from mdp.aggregation import AggregationService
from mdp.api import parse_time
from mdp.backfill import Backfiller
from mdp.normalizer import Normalizer, Rejected, RejectReason
from mdp.schema import Trade
from mdp.sources import binance, engine
from mdp.storage.memory import MemoryStore
from mdp.streams import DLQ_STREAM, encode_trade, trades_stream
from mdp.timeframes import Timeframe, to_ms
from tests.helpers import at, trade
from tests.test_backfill import FakeVenue

SYMBOL = "BTC-USDT"


async def send(redis: aioredis.Redis, *trades: Trade) -> None:
    for t in trades:
        await redis.xadd(trades_stream(t.symbol), encode_trade(t))  # type: ignore[arg-type]


def service(redis: aioredis.Redis, store: MemoryStore) -> AggregationService:
    return AggregationService(redis, store, [SYMBOL], idle_grace_ms=None)


async def drain(svc: AggregationService) -> None:
    await svc.start()
    while await svc.poll():
        pass


def test_the_same_trade_number_in_two_symbols_is_two_trades() -> None:
    symbols = {"BTCUSDT": "BTC-USDT", "ETHUSDT": "ETH-USDT"}
    events = [
        e
        for venue in symbols
        for e in binance.parse_message(
            f'{{"e":"trade","s":"{venue}","t":7,"p":"1","q":"1","T":1790000000000,"m":true}}',
            symbols,
        )
    ]
    trades = [e for e in events if isinstance(e, Trade)]
    normalizer = Normalizer(symbols.values(), clock=lambda: at(10**6))

    assert len({t.trade_id for t in trades}) == 2
    assert all(isinstance(normalizer.admit(t), Trade) for t in trades)
    same_id = [trade(at(0), trade_id=7, symbol=s) for s in symbols.values()]
    assert all(isinstance(normalizer.admit(t), Trade) for t in same_id)


async def test_redelivery_after_the_commit_is_not_dead_lettered_as_late(
    redis: aioredis.Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = MemoryStore()
    await send(redis, trade(at(0, 1), trade_id=1), trade(at(3), trade_id=2))
    crashed = service(redis, store)

    async def crash(*_: object) -> None:
        raise ConnectionError("died before the acknowledgement")

    monkeypatch.setattr(crashed, "_finish", crash)
    with pytest.raises(ConnectionError):
        await drain(crashed)

    await drain(service(redis, store))

    assert await redis.xlen(DLQ_STREAM) == 0


async def test_an_open_higher_candle_does_not_overwrite_repaired_minutes(
    redis: aioredis.Redis,
) -> None:
    store = MemoryStore()
    await send(redis, trade(at(0, 1), trade_id=1), trade(at(5, 30), trade_id=2))
    svc = service(redis, store)
    await drain(svc)
    await Backfiller(store, FakeVenue()).repair(SYMBOL, 60 * 60_000)

    await send(redis, trade(at(61), trade_id=3))
    while await svc.poll():
        pass

    hour = store.candles[(SYMBOL, Timeframe.H1, to_ms(at(0)))]
    minutes = [
        c
        for (_, tf, time), c in store.candles.items()
        if tf is Timeframe.M1 and time < to_ms(at(60))
    ]
    assert hour.closed
    assert hour.volume == sum((c.volume for c in minutes), Decimal(0))
    assert hour.trades == sum(c.trades for c in minutes) > 2


async def test_a_non_utf8_engine_entry_is_refused_not_fatal(redis: aioredis.Redis) -> None:
    await redis.xadd("engine", {"data": b'{"symbol":"\xff"}'})

    messages = engine.redis_stream_messages(redis, "engine", block_ms=10)
    raw = await anext(messages)
    [event] = engine.parse_message(raw, engine.DEFAULT_FORMAT, {})

    assert isinstance(event, Rejected)
    assert event.reason is RejectReason.MALFORMED


@pytest.mark.parametrize("value", ["0001-01-01T00:00:00+14:00"])
def test_a_time_before_the_calendar_is_refused(value: str) -> None:
    with pytest.raises(HTTPException):
        parse_time(value)
