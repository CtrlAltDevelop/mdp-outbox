"""Live channels: what a client may ask of a subscription, and server-sent events."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Iterator
from typing import Any

import httpx
import pytest
import redis.asyncio as aioredis

from mdp import sse
from mdp.hub import CandleHub, Client, Delivery
from mdp.schema import Candle
from mdp.storage.memory import MemoryStore
from mdp.subscriptions import Subscription
from tests.conftest import DATABASE_URL, REDIS_URL
from tests.test_api import CHANNEL, Harness, candle, harness

ETH = "candles:ETH-USDT:1m"


@pytest.fixture
def api() -> Iterator[Harness]:
    store = MemoryStore()
    rows = [candle(m, str(100 + m)) for m in range(5)] + [candle(5, "105", closed=False)]
    store.candles.update({c.key: c for c in rows})
    yield from harness(store)


def ask(ws: Any, **request: Any) -> Any:
    ws.send_json(request)
    return ws.receive_json()


def test_many_channels_and_every_symbol_in_one_request(api: Harness) -> None:
    with api.client.websocket_connect("/v1/ws") as ws:
        reply = ask(ws, op="subscribe", channels=["candles:*:1m", "trades:BTC-USDT"], closed_only=0)
        assert reply["error"] == "`closed_only` must be true or false"
        reply = ask(ws, op="subscribe", channels=["candles:*:5m", "trades:BTC-USDT"])
        held = ["candles:BTC-USDT:5m", "candles:ETH-USDT:5m", "trades:BTC-USDT"]
        assert reply == {"op": "subscribed", "channels": held}
        assert ask(ws, op="subscriptions") == {"op": "subscriptions", "channels": held}
        assert ask(ws, op="unsubscribe", channel="candles:*:5m") == {
            "op": "unsubscribed",
            "channels": held[:2],
        }
        assert ask(ws, op="subscriptions")["channels"] == held[2:]


def test_a_request_with_one_bad_channel_subscribes_nothing(api: Harness) -> None:
    with api.client.websocket_connect("/v1/ws") as ws:
        reply = ask(ws, op="subscribe", channels=["candles:ETH-USDT:5m", "candles:DOGE-USDT:5m"])
        assert (reply["op"], reply["error"]) == ("error", "unknown channel")
        assert ask(ws, op="subscriptions")["channels"] == []
        bad: list[Any] = ["candles:*", "trades:*x", 5, [[]], None]
        for channels in bad:
            assert ask(ws, op="subscribe", channels=channels)["op"] == "error"


def test_ping_is_answered_with_the_server_time(api: Harness) -> None:
    with api.client.websocket_connect("/v1/ws") as ws:
        reply = ask(ws, op="ping")
    assert reply["op"] == "pong"
    assert abs(reply["time"] - time.time() * 1000) < 5_000


def test_history_comes_before_the_current_candle(api: Harness) -> None:
    with api.client.websocket_connect("/v1/ws") as ws:
        assert ask(ws, op="subscribe", channel=CHANNEL, history=2)["op"] == "subscribed"
        history = ws.receive_json()
        assert [c["close"] for c in history["history"]] == ["103", "104"]  # closed, oldest first
        assert ws.receive_json()["data"]["close"] == "105"


@pytest.mark.parametrize(
    "options",
    [
        {"history": 5_001},
        {"history": -1},
        {"history": True},
        {"history": "5"},
        {"throttle_ms": 99},
        {"throttle_ms": 1.5},
        {"closed_only": "yes"},
        {"channels": ["trades:BTC-USDT"], "history": 5},
        {"channels": ["candles:*:1m"], "history": 2_501},
    ],
)
def test_bad_options_are_refused(api: Harness, options: dict[str, Any]) -> None:
    with api.client.websocket_connect("/v1/ws") as ws:
        assert ask(ws, **{"op": "subscribe", "channels": [CHANNEL], **options})["op"] == "error"


def test_closed_only_brings_no_open_candle(api: Harness) -> None:
    with api.client.websocket_connect("/v1/ws") as ws:
        ask(ws, op="subscribe", channel=CHANNEL, closed_only=True)
        api.publish(candle(5, "106", closed=False))
        api.publish(candle(5, "107", closed=True))
        assert ws.receive_json()["data"]["close"] == "107"


@pytest.fixture
async def hub(redis: aioredis.Redis) -> AsyncIterator[CandleHub]:
    hub = CandleHub(redis)
    await hub.start()
    yield hub
    await hub.stop()


def send(hub: CandleHub, update: Candle) -> None:
    hub._dispatch({"channel": CHANNEL, "data": update.model_dump_json()})


def closes(client: Client) -> list[str]:
    out = []
    while not client.queue.empty():
        out.append(json.loads(client.queue.get_nowait() or "{}")["data"]["close"])
    return out


async def test_throttling_keeps_the_newest_and_never_delays_a_close(hub: CandleHub) -> None:
    slow, fast = hub.connect(), hub.connect()
    await hub.subscribe(slow, CHANNEL, Delivery(throttle_s=0.1))
    await hub.subscribe(fast, CHANNEL)

    for close in ("1", "2", "3"):
        send(hub, candle(0, close, closed=False))
    assert closes(slow) == ["1"]
    assert closes(fast) == ["1", "2", "3"]

    await asyncio.sleep(0.15)
    assert closes(slow) == ["3"]  # the newest one, once

    send(hub, candle(0, "4", closed=False))
    send(hub, candle(0, "5", closed=True))
    assert closes(slow) == ["5"]  # at once, and "4" is out of date
    await asyncio.sleep(0.15)
    assert closes(slow) == []


async def test_a_held_frame_of_the_next_candle_survives_a_late_close(hub: CandleHub) -> None:
    client = hub.connect()
    await hub.subscribe(client, CHANNEL, Delivery(throttle_s=0.05))
    send(hub, candle(0, "1", closed=False))
    send(hub, candle(1, "2", closed=False))
    send(hub, candle(0, "1", closed=True))
    await asyncio.sleep(0.1)
    assert closes(client) == ["1", "1", "2"]


async def test_leaving_cancels_what_is_held(hub: CandleHub) -> None:
    client = hub.connect()
    await hub.subscribe(client, CHANNEL, Delivery(throttle_s=0.05))
    send(hub, candle(0, "1", closed=False))
    send(hub, candle(0, "2", closed=False))
    await hub.disconnect(client)
    await asyncio.sleep(0.1)
    assert closes(client) == ["1"]
    assert (client.timers, client.held, hub.clients) == ({}, {}, 0)


async def test_events_carry_the_websocket_frames(
    hub: CandleHub, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(sse, "HEARTBEAT_S", 0.05)
    events = sse.events(hub, Subscription((CHANNEL,)))
    assert await anext(events) == ": connected\n\n"
    assert await anext(events) == ": keep-alive\n\n"
    send(hub, candle(0, "7"))
    event = await anext(events)
    assert event.startswith("data: ")
    assert event.endswith("\n\n")
    assert json.loads(event[6:])["data"]["close"] == "7"
    await events.aclose()  # type: ignore[attr-defined]
    assert (hub.clients, hub.channels()) == (0, [])


async def test_a_reader_that_falls_behind_is_cut_off(redis: aioredis.Redis) -> None:
    hub = CandleHub(redis, client_queue_size=2)
    await hub.start()
    events = sse.events(hub, Subscription((CHANNEL,)))
    await anext(events)
    reading = asyncio.ensure_future(anext(events))
    while CHANNEL not in hub.channels():  # noqa: ASYNC110
        await asyncio.sleep(0.01)
    for _ in range(5):
        send(hub, candle(0))
    await reading
    rest = [event async for event in events]
    assert len(rest) < 4
    assert hub.clients == 0
    await hub.stop()


@pytest.mark.parametrize(
    ("query", "status"),
    [
        ("", 422),
        ("channel=candles:DOGE-USDT:1m", 422),
        ("channel=trades:BTC-USDT&closed_only=true", 422),
        ("channel=candles:BTC-USDT:1m&throttle_ms=5", 422),
    ],
)
def test_bad_streams_are_refused(api: Harness, query: str, status: int) -> None:
    assert api.client.get(f"/v1/stream?{query}").status_code == status


def _gauges(text: str) -> dict[str, float]:
    lines = [line.split() for line in text.splitlines() if line.startswith("mdp_ws_c")]
    return {name: float(value) for name, value in lines}


@pytest.mark.skipif(
    sys.platform == "win32" or not (REDIS_URL and DATABASE_URL), reason="needs real services"
)
def test_a_server_with_an_open_stream_still_stops_on_sigterm() -> None:
    server = subprocess.Popen(
        [sys.executable, "-m", "mdp.cli", "api"],
        env=os.environ
        | {
            "MDP_REDIS_URL": REDIS_URL,
            "MDP_DATABASE_URL": DATABASE_URL,
            "MDP_API_HOST": "127.0.0.1",
            "MDP_API_PORT": "56311",
        },
        stderr=subprocess.PIPE,
        text=True,
    )
    assert server.stderr is not None
    try:
        while "running on" not in (line := server.stderr.readline()):
            assert line, "the server ended early"
        url = f"http://127.0.0.1:56311/v1/stream?channel={CHANNEL}"
        with httpx.stream("GET", url, timeout=10) as response:
            assert next(response.iter_lines()) == ": connected"
        metrics = "http://127.0.0.1:56311/metrics/"
        deadline = time.monotonic() + 5
        while any(_gauges(httpx.get(metrics).text).values()):
            assert time.monotonic() < deadline, "a client that left is still held"
            time.sleep(0.05)
        with httpx.Client(timeout=10) as http, http.stream("GET", url) as response:
            assert response.headers["content-type"].startswith("text/event-stream")
            assert next(response.iter_lines()) == ": connected"
            started = time.monotonic()
            server.send_signal(signal.SIGTERM)
            server.wait(timeout=9)  # Docker would kill it after ten
            assert time.monotonic() - started < 9
        assert "shutdown complete" in server.stderr.read()
    finally:
        server.kill()
        server.stderr.close()


async def test_an_event_stream_over_the_limit_ends_at_once(hub: CandleHub) -> None:
    client = hub.connect()
    assert [frame async for frame in sse.events(hub, Subscription((CHANNEL,)), 1)] == []
    await hub.leave(client)
