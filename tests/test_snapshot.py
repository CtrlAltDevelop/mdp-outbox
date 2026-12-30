"""The current candle sent on subscribe, and its order against live updates."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Any

import pytest
import redis.asyncio as aioredis

from mdp.hub import CandleHub, Client
from mdp.schema import Candle
from mdp.storage.memory import MemoryStore
from mdp.timeframes import Timeframe
from tests.test_api import CHANNEL, candle, harness


def open_candle(close: str = "100", *, trades: int = 3) -> Candle:
    return candle(0, close, closed=False).model_copy(update={"trades": trades})


def live(hub: CandleHub, update: Candle) -> None:
    hub._dispatch({"channel": CHANNEL, "data": update.model_dump_json()})


def queued(client: Client) -> list[str]:
    frames = []
    while not client.queue.empty():
        frames.append(json.loads(client.queue.get_nowait() or "{}")["data"]["close"])
    return frames


class Snapshots:
    """Stands in for the store: returns ``result``, after ``meanwhile`` has happened."""

    def __init__(self, result: Candle | None) -> None:
        self.result = result
        self.meanwhile: list[Candle] = []
        self.hub: CandleHub

    async def __call__(self, symbol: str, tf: Timeframe) -> Candle | None:
        for update in self.meanwhile:
            live(self.hub, update)
        return self.result


@pytest.fixture
async def snapshots(redis: aioredis.Redis) -> AsyncIterator[Snapshots]:
    source = Snapshots(open_candle("100"))
    source.hub = CandleHub(redis, latest=source)
    await source.hub.start()
    yield source
    await source.hub.stop()


async def subscribed(source: Snapshots) -> Client:
    client = source.hub.connect()
    await source.hub.subscribe(client, CHANNEL)
    await source.hub.send_snapshot(client, CHANNEL)
    return client


async def test_the_snapshot_is_queued(snapshots: Snapshots) -> None:
    assert queued(await subscribed(snapshots)) == ["100"]


async def test_a_snapshot_overtaken_by_a_live_update_is_not_sent(snapshots: Snapshots) -> None:
    snapshots.meanwhile = [open_candle("101", trades=4)]

    assert queued(await subscribed(snapshots)) == ["101"]


async def test_an_update_older_than_the_snapshot_is_dropped(snapshots: Snapshots) -> None:
    client = await subscribed(snapshots)

    live(snapshots.hub, open_candle("99", trades=2))  # published before the read, arrives after
    live(snapshots.hub, open_candle("102", trades=5))

    assert queued(client) == ["100", "102"]


async def test_no_snapshot_after_unsubscribing(snapshots: Snapshots) -> None:
    client = snapshots.hub.connect()
    await snapshots.hub.subscribe(client, CHANNEL)
    await snapshots.hub.unsubscribe(client, CHANNEL)
    await snapshots.hub.send_snapshot(client, CHANNEL)

    assert queued(client) == []


async def test_a_failing_read_costs_only_the_snapshot(redis: aioredis.Redis) -> None:
    async def down(symbol: str, tf: Timeframe) -> Candle | None:
        raise ConnectionError

    hub = CandleHub(redis, latest=down)
    client = hub.connect()
    await hub.subscribe(client, CHANNEL)
    await hub.send_snapshot(client, CHANNEL)

    live(hub, open_candle("101"))
    assert queued(client) == ["101"]
    await hub.stop()


def subscribe_over_websocket(stored: Candle) -> list[Any]:
    store = MemoryStore()
    store.candles[stored.key] = stored
    for h in harness(store):
        with h.client.websocket_connect("/v1/ws") as ws:
            ws.send_json({"op": "subscribe", "channel": CHANNEL})
            frames = [ws.receive_json()]
            ws.send_json({"op": "dance", "channel": CHANNEL})  # a marker after the snapshot
            while frames[-1].get("op") != "error":
                frames.append(ws.receive_json())
            # The writer task may still hold the snapshot when the marker is answered.
            if len(frames) == 2 and not stored.closed:
                frames.insert(1, ws.receive_json())
    return frames


def test_subscribing_sends_the_open_candle_after_the_ack() -> None:
    frames = subscribe_over_websocket(open_candle("100"))

    assert frames[0] == {"op": "subscribed", "channel": CHANNEL}
    [snapshot] = [f for f in frames if "data" in f]
    assert (snapshot["channel"], snapshot["data"]["close"]) == (CHANNEL, "100")


def test_an_old_closed_candle_is_not_a_current_one() -> None:
    frames = subscribe_over_websocket(candle(0))

    assert not [f for f in frames if "data" in f]


async def test_nothing_stored_sends_nothing(snapshots: Snapshots) -> None:
    snapshots.result = None

    assert queued(await subscribed(snapshots)) == []


async def test_a_closing_candle_with_fewer_trades_than_the_snapshot_is_sent(
    snapshots: Snapshots,
) -> None:
    client = await subscribed(snapshots)

    # Rebuilt from minutes a venue without trade counts repaired.
    live(snapshots.hub, open_candle("103", trades=1).model_copy(update={"closed": True}))

    assert queued(client) == ["100", "103"]
