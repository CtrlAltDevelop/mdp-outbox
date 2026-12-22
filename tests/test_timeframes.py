"""15m and 4h: live, rolled up from existing history, and across the upgrade."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import psycopg
import pytest
import redis.asyncio as aioredis

from mdp.aggregation import AggregationService
from mdp.aggregator import Aggregator
from mdp.schema import Candle, Trade
from mdp.storage import Store
from mdp.storage.memory import MemoryStore
from mdp.storage.timescale import TimescaleStore, migrate
from mdp.streams import encode_trade, trades_stream
from mdp.timeframes import TIMEFRAMES, Timeframe, from_ms, to_ms
from tests.conftest import DATABASE_URL
from tests.helpers import at, latest, trade
from tests.test_store import candle

M15, H4 = Timeframe.M15, Timeframe.H4


def test_buckets_align_to_utc() -> None:
    ts = to_ms(at(52))  # 2026-09-24T10:52Z

    assert from_ms(M15.floor(ts)) == datetime.fromisoformat("2026-09-24T10:45:00+00:00")
    assert from_ms(H4.floor(ts)) == datetime.fromisoformat("2026-09-24T08:00:00+00:00")
    assert [tf.value for tf in TIMEFRAMES] == ["1m", "5m", "15m", "30m", "1h", "2h", "4h", "1d"]


async def test_rollup_writes_the_partial_first_bucket(store: Store) -> None:
    """History starting mid-bucket still gets that bucket, as 5m and 1h do."""
    async with store.transaction() as tx:
        await tx.upsert_candles([candle(m, trades=1) for m in range(7, 30)])

    await store.rollup("BTC-USDT", M15, to_ms(at(7)), to_ms(at(30)))

    fifteens = await store.get_candles("BTC-USDT", M15, 0, to_ms(at(60)), 10)
    assert [(c.time, c.trades) for c in fifteens] == [(to_ms(at(0)), 8), (to_ms(at(15)), 15)]


HISTORY = [
    trade(at(m, 1), str(100 + m % 7), trade_id=m + 1) for m in range(40)
]  # one trade a minute from 10:00


async def forget_the_new_timeframes(store: MemoryStore) -> None:
    """Leave the store as the previous version would have: no 15m or 4h anywhere."""
    for key in [k for k in store.candles if k[1] in (M15, H4)]:
        del store.candles[key]
    state = store.states["BTC-USDT"]
    state["open"] = [b for b in state["open"] if b["tf"] not in ("15m", "4h")]


async def feed(redis: aioredis.Redis, store: MemoryStore, trades: list[Trade]) -> None:
    for t in trades:
        await redis.xadd(trades_stream(t.symbol), encode_trade(t))  # type: ignore[arg-type]
    service = AggregationService(redis, store, ["BTC-USDT"], idle_grace_ms=None)
    await service.start()
    while await service.poll():
        pass


async def test_an_upgrade_mid_bucket_keeps_the_history_of_the_open_candles(
    redis: aioredis.Redis,
) -> None:
    store = MemoryStore()
    await feed(redis, store, HISTORY[:38])
    await forget_the_new_timeframes(store)

    await feed(redis, store, HISTORY[38:])

    expected: dict[tuple[str, Timeframe, int], Candle] = latest(
        Aggregator().process(HISTORY).candles
    )
    for key in (("BTC-USDT", M15, to_ms(at(30))), ("BTC-USDT", H4, H4.floor(to_ms(at(0))))):
        assert store.candles[key] == expected[key]


@pytest.mark.timescale
async def test_migrate_rolls_up_existing_history_once(timescale: TimescaleStore) -> None:
    watermark = to_ms(at(250))  # 14:10: the 08:00 and 12:00 4h buckets are 08-12, 12-16
    async with timescale.transaction() as tx:
        await tx.upsert_candles([candle(m, trades=1) for m in (7, 8, 20, 119, 130, 245, 249)])
        await tx.save_states({"BTC-USDT": {"watermark": watermark, "open": []}})
    async with await psycopg.AsyncConnection.connect(DATABASE_URL, autocommit=True) as conn:
        await conn.execute("DELETE FROM schema_migrations")

    await migrate(DATABASE_URL)

    async def buckets(tf: Timeframe) -> list[tuple[int, int, Decimal | None]]:
        rows = await timescale.get_candles("BTC-USDT", tf, 0, to_ms(at(600)), 100)
        return [(c.time, c.trades, c.buy_volume) for c in rows]

    # The partial first bucket is there; the ones the watermark has not passed are not.
    assert [(t, n) for t, n, _ in await buckets(M15)] == [
        (to_ms(at(0)), 2),
        (to_ms(at(15)), 1),
        (to_ms(at(105)), 1),
        (to_ms(at(120)), 1),
    ]
    assert await buckets(H4) == [(to_ms(at(-120)), 4, None)]  # 08:00-12:00

    async with timescale.transaction() as tx:
        await tx.upsert_candles([candle(9, trades=1)])
    await migrate(DATABASE_URL)  # a later start does not roll up again
    assert (await buckets(M15))[0][1] == 2
