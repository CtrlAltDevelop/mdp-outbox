"""The cheaper paths give the same answers with fewer reads and writes."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import redis.asyncio as aioredis

from mdp.backfill import Backfiller
from mdp.hub import CandleHub
from mdp.schema import Candle
from mdp.storage import DayStats, Store
from mdp.storage.memory import MemoryStore
from mdp.timeframes import Timeframe, to_ms
from tests.helpers import at
from tests.test_backfill import FakeVenue
from tests.test_store import candle

CHANNEL = "candles:BTC-USDT:1m"


async def test_clients_arriving_together_share_the_snapshot_read(redis: aioredis.Redis) -> None:
    reads = 0

    async def latest(symbol: str, tf: Timeframe) -> Candle:
        nonlocal reads
        reads += 1
        await asyncio.sleep(0.02)
        return candle(0, closed=False)

    hub = CandleHub(redis, latest=latest)
    clients = [hub.connect() for _ in range(20)]
    for client in clients:
        await hub.subscribe(client, CHANNEL)

    await asyncio.gather(*(hub.send_snapshot(c, CHANNEL) for c in clients))

    assert reads == 1
    assert all(c.queue.qsize() == 1 for c in clients)

    late = hub.connect()
    await hub.subscribe(late, CHANNEL)
    await hub.send_snapshot(late, CHANNEL)
    assert reads == 2  # nothing is cached: a later subscriber reads again
    await hub.stop()


async def test_a_subscriber_never_joins_a_read_that_began_before_it(
    redis: aioredis.Redis,
) -> None:
    release = asyncio.Event()
    reads = 0

    async def latest(symbol: str, tf: Timeframe) -> Candle:
        nonlocal reads
        reads += 1
        seen = reads
        await release.wait()
        return candle(0, trades=seen, closed=False)

    hub = CandleHub(redis, latest=latest)
    first, second = hub.connect(), hub.connect()
    await hub.subscribe(first, CHANNEL)
    one = asyncio.create_task(hub.send_snapshot(first, CHANNEL))
    await asyncio.sleep(0.01)  # the first read is now in flight
    await hub.subscribe(second, CHANNEL)
    two = asyncio.create_task(hub.send_snapshot(second, CHANNEL))
    await asyncio.sleep(0.01)
    release.set()
    await asyncio.gather(one, two)

    assert '"trades":2' in await second.next_frame()
    await hub.stop()


async def test_day_stats_match_the_minutes(store: Store) -> None:
    async with store.transaction() as tx:
        await tx.upsert_candles(
            [candle(0, o="100", h="130"), candle(1, lo="80"), candle(2, c="107")]
        )

    stats = await store.day_stats(["BTC-USDT", "ETH-USDT"], to_ms(at(0)), to_ms(at(3)))

    assert stats == {
        "BTC-USDT": DayStats(
            time=to_ms(at(2)),
            open=candle(0).open,
            last=candle(2, c="107").close,
            high=candle(0, h="130").high,
            low=candle(1, lo="80").low,
            volume=candle(0).volume * 3,
            quote_volume=candle(0).quote_volume * 2 + candle(2, c="107").quote_volume,
        )
    }


async def test_a_backfill_rolls_up_only_the_range_it_wrote() -> None:
    ends: dict[Timeframe, int] = {}

    class Recording(MemoryStore):
        @asynccontextmanager
        async def transaction(self) -> AsyncIterator[Any]:
            async with super().transaction() as tx:
                rollup = tx.rollup

                async def record(symbol: str, tf: Timeframe, start_ms: int, end_ms: int) -> int:
                    ends[tf] = end_ms
                    return await rollup(symbol, tf, start_ms, end_ms)

                tx.rollup = record  # type: ignore[method-assign]
                yield tx

    clock = lambda: to_ms(at(3 * 24 * 60))  # noqa: E731
    await Backfiller(Recording(), FakeVenue(), clock_ms=clock).backfill(
        "BTC-USDT", to_ms(at(0)), to_ms(at(7))
    )

    assert ends[Timeframe.M5] == to_ms(at(10))
    assert ends[Timeframe.H1] == to_ms(at(60))


async def test_checkpoints_are_saved_together(store: Store) -> None:
    states = {"BTC-USDT": {"watermark": 1}, "ETH-USDT": {"watermark": 2}}
    async with store.transaction() as tx:
        await tx.save_states(states)

    assert await store.load_states(list(states)) == states
