"""Stopping, or dying, never loses a trade the engine's stream has handed over."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import subprocess
import sys
from collections.abc import AsyncIterator

import pytest
import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from mdp.ingest import IngestService
from mdp.normalizer import Normalizer, SourceEvent
from mdp.sources.engine import EngineSource
from mdp.streams import trades_stream
from tests.conftest import REDIS_URL
from tests.helpers import at, trade

ENGINE = "engine:trades"
STREAM = trades_stream("BTC-USDT")


async def publish(redis: aioredis.Redis, count: int, kind: str = "trade") -> None:
    for i in range(count):
        event = {"type": kind, "trade_id": i, "symbol": "BTC-USDT", "price": 1, "qty": 1}
        await redis.xadd(
            ENGINE, {"data": json.dumps(event | {"taker_side": "buy", "ts": 1_727_172_000_000 + i})}
        )


def engine_ingest(redis: aioredis.Redis) -> IngestService:
    return IngestService(
        EngineSource.over_redis(redis, ENGINE, ["BTC-USDT"]), Normalizer(["BTC-USDT"]), redis
    )


async def pending(redis: aioredis.Redis) -> int:
    return int((await redis.xpending(ENGINE, "mdp-ingest"))["pending"])


async def until(condition: object, expect: int) -> None:
    async with asyncio.timeout(5):
        while await condition() != expect:  # type: ignore[operator]  # noqa: ASYNC110
            await asyncio.sleep(0.01)


@pytest.mark.skipif(not REDIS_URL, reason="fakeredis has no socket to time out")
async def test_a_quiet_engine_does_not_end_the_ingester(redis: aioredis.Redis) -> None:
    # redis-py gives up on a silent socket after 5 s unless told otherwise.
    async with aioredis.Redis.from_url(REDIS_URL, socket_timeout=2) as impatient:
        task = asyncio.create_task(engine_ingest(impatient).run())
        await asyncio.sleep(2.5)
        assert not task.done()
        await publish(redis, 3)
        await until(lambda: redis.xlen(STREAM), 3)
        task.cancel()


async def test_an_engine_entry_is_acknowledged_only_once_its_trade_is_written(
    redis: aioredis.Redis,
) -> None:
    await publish(redis, 20)

    class Dying(IngestService):
        async def _send(self, *_: object) -> None:
            await asyncio.sleep(0.2)  # the reader hands over everything meanwhile
            raise ConnectionError("killed before the write")

    source = EngineSource.over_redis(redis, ENGINE, ["BTC-USDT"])
    with pytest.raises(ExceptionGroup):
        await Dying(source, Normalizer(["BTC-USDT"]), redis).run()
    assert await redis.xlen(STREAM) == 0

    task = asyncio.create_task(engine_ingest(redis).run())
    await until(lambda: redis.xlen(STREAM), 20)
    await until(lambda: pending(redis), 0)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def test_events_that_are_not_trades_are_acknowledged_too(redis: aioredis.Redis) -> None:
    await publish(redis, 5, kind="order_accepted")
    task = asyncio.create_task(engine_ingest(redis).run())

    async def read_and_settled() -> int:
        with contextlib.suppress(ResponseError):  # until the ingester creates the stream
            groups = await redis.xinfo_groups(ENGINE)
            return sum(g["entries-read"] == 5 and g["pending"] == 0 for g in groups)
        return 0

    await until(read_and_settled, 1)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


class Feed:
    """Yields its trades at once, then stays open like a live feed."""

    name = "feed"

    async def events(self) -> AsyncIterator[SourceEvent]:
        for i in range(50):
            yield trade(at(0, i / 10), trade_id=i)
        await asyncio.sleep(3600)


async def test_stopping_the_ingester_writes_what_it_has_read(redis: aioredis.Redis) -> None:
    class Slow(IngestService):
        async def _send(self, *args: object) -> None:
            await asyncio.sleep(0.05)
            await super()._send(*args)  # type: ignore[arg-type]

    service = Slow(Feed(), Normalizer(["BTC-USDT"]), redis, batch_size=10)
    run = asyncio.create_task(service.run())
    await asyncio.sleep(0.02)

    service.stop()
    await asyncio.wait_for(run, 5)

    assert await redis.xlen(STREAM) == 50


@pytest.mark.skipif(sys.platform == "win32" or not REDIS_URL, reason="needs POSIX and Redis")
def test_sigterm_ends_a_worker_cleanly() -> None:
    # A container's PID 1 ignores SIGTERM unless it handles it, and is then killed.
    process = subprocess.Popen(
        [sys.executable, "-m", "mdp.cli", "ingest"],
        env=os.environ | {"MDP_REDIS_URL": REDIS_URL, "MDP_METRICS_PORT": "56310"},
        stderr=subprocess.PIPE,
        text=True,
    )
    assert process.stderr is not None
    line = process.stderr.readline()
    assert "ingesting" in line
    process.send_signal(signal.SIGTERM)
    assert process.wait(timeout=10) == 0
