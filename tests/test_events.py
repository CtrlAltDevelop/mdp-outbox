"""Closed candles to a stream and to a webhook: none lost, whatever dies in between."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest
import redis.asyncio as aioredis
from pydantic import ValidationError

from mdp.aggregation import AggregationService
from mdp.config import Settings
from mdp.schema import Candle
from mdp.storage import Store
from mdp.streams import CANDLES_STREAM, encode_trade, trades_stream
from mdp.timeframes import Timeframe
from mdp.webhook import WebhookService, sign
from tests.conftest import REDIS_URL
from tests.helpers import at, trade
from tests.test_store import candle

SYMBOL = "BTC-USDT"


def service(redis: aioredis.Redis, store: Store, *, events: bool = True) -> AggregationService:
    return AggregationService(redis, store, [SYMBOL], idle_grace_ms=None, candle_events=events)


async def send(redis: aioredis.Redis, *minutes: float) -> None:
    for m in minutes:
        fields = encode_trade(trade(at(m), trade_id=int(m * 10)))
        await redis.xadd(trades_stream(SYMBOL), fields)  # type: ignore[arg-type]


async def events(redis: aioredis.Redis) -> list[tuple[str, int]]:
    entries: Any = await redis.xrange(CANDLES_STREAM)
    rows = [json.loads(fields[b"data"]) for _, fields in entries]
    assert all(row["closed"] for row in rows)
    return [(row["tf"], row["time"]) for row in rows]


async def test_closed_candles_are_sent_once_in_order(redis: aioredis.Redis, store: Store) -> None:
    svc = service(redis, store)
    await svc.start()
    await send(redis, 0, 0.5, 1, 2, 5.2)
    await svc.poll()

    sent = await events(redis)
    assert [e for e in sent if e[0] == "1m"] == [("1m", candle(m).time) for m in (0, 1, 2)]
    assert ("5m", candle(0).time) in sent
    assert await store.pending_events([SYMBOL], 10) == []


async def test_nothing_is_written_unless_asked(redis: aioredis.Redis, store: Store) -> None:
    svc = service(redis, store, events=False)
    await svc.start()
    await send(redis, 0, 5)
    await svc.poll()
    assert await events(redis) == []
    assert await store.pending_events([SYMBOL], 10) == []


async def test_a_crash_after_the_commit_loses_no_event(
    redis: aioredis.Redis, store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    svc = service(redis, store)
    await svc.start()
    await send(redis, 0, 5)

    async def crash(*_: object) -> None:
        raise ConnectionError

    monkeypatch.setattr(svc, "_finish", crash)
    with pytest.raises(ConnectionError):
        await svc.poll()
    assert await events(redis) == []

    await service(redis, store).start()
    assert ("1m", candle(0).time) in await events(redis)


def webhook(
    redis: aioredis.Redis, handler: Callable[[httpx.Request], httpx.Response], **options: Any
) -> WebhookService:
    async def no_wait(_: float) -> None: ...

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return WebhookService(redis, http, "https://hook.example/x", sleep=no_wait, **options)


async def emit(redis: aioredis.Redis, *candles: Candle) -> None:
    for c in candles:
        await redis.xadd(CANDLES_STREAM, {"data": c.model_dump_json()})


async def pending(redis: aioredis.Redis) -> int:
    return int((await redis.xpending(CANDLES_STREAM, "webhook"))["pending"])


async def test_a_batch_is_repeated_until_the_endpoint_accepts_it(redis: aioredis.Redis) -> None:
    answers: list[httpx.Response | httpx.ConnectError] = [
        httpx.Response(500),
        httpx.ConnectError("down"),
        httpx.Response(204),
    ]
    bodies: list[bytes] = []

    def endpoint(request: httpx.Request) -> httpx.Response:
        bodies.append(request.content)
        timestamp = request.headers["X-MDP-Timestamp"]
        assert request.headers["X-MDP-Signature"] == sign("s3", timestamp, request.content)
        answer = answers.pop(0)
        if isinstance(answer, httpx.ConnectError):
            raise answer
        return answer

    await emit(redis, candle(0), candle(0, tf=Timeframe.H1), candle(1))
    hook = webhook(redis, endpoint, secret="s3", timeframes=[Timeframe.M1])
    await hook.start()
    while await hook.poll() or bodies == []:
        pass

    assert len(bodies) == 3
    assert len(set(bodies)) == 1
    assert [c["time"] for c in json.loads(bodies[0])["candles"]] == [candle(0).time, candle(1).time]
    assert await pending(redis) == 0


async def test_what_a_dead_process_was_sending_is_sent_again(redis: aioredis.Redis) -> None:
    def dies(_: httpx.Request) -> httpx.Response:
        raise KeyboardInterrupt

    await emit(redis, candle(0))
    first = webhook(redis, dies)
    await first.start()
    await first.poll()  # nothing left over from before
    with pytest.raises(KeyboardInterrupt):
        await first.poll()
    assert await pending(redis) == 1

    got: list[httpx.Request] = []

    def accepts(request: httpx.Request) -> httpx.Response:
        got.append(request)
        return httpx.Response(200)

    second = webhook(redis, accepts)
    await second.start()
    await second.poll()
    assert len(got) == 1
    assert "X-MDP-Signature" not in got[0].headers
    assert await pending(redis) == 0


@pytest.mark.skipif(not REDIS_URL, reason="fakeredis has no socket to time out")
async def test_a_quiet_stream_is_waited_out(redis: aioredis.Redis) -> None:
    got = asyncio.Event()

    def accepts(_: httpx.Request) -> httpx.Response:
        got.set()
        return httpx.Response(200)

    async with aioredis.Redis.from_url(REDIS_URL, socket_timeout=2) as impatient:
        task = asyncio.create_task(webhook(impatient, accepts).run())
        await asyncio.sleep(2.5)
        assert not task.done()
        await emit(redis, candle(0))
        async with asyncio.timeout(3):
            await got.wait()
        task.cancel()


@pytest.mark.parametrize(
    "bad",
    [
        {"webhook_url": "ftp://x"},
        {"webhook_timeframes": "7m"},
        {"trade_retention_days": 0},
        {"candle_retention_days": -1},
        {"log_format": "xml"},
    ],
)
def test_settings_are_checked(bad: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        Settings(**bad)
