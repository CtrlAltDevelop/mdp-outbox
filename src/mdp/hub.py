"""WebSocket fan-out: one Redis subscription per channel, however many clients.

A thousand charts on ``candles:BTC-USDT:1m`` cost one Redis subscription and
one decode per update; each frame is built once and handed to every
subscriber's queue. The first client on a channel subscribes it in Redis and
the last one to leave unsubscribes it.

Every client has a bounded queue. A client that cannot keep up — its queue is
full — is disconnected rather than buffered without limit or allowed to slow
the others down. That costs it nothing it cannot recover: frames are whole
candle snapshots, so on reconnecting it reloads history over REST and the next
update brings it current.

A new subscriber is also sent the current candle from the store. It is read
while live frames keep flowing, so it is dropped if one arrived first (that one
is a whole snapshot, and newer), and live frames older than it are dropped.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import redis.asyncio as aioredis
from redis.exceptions import RedisError

from mdp.metrics import WS_CHANNELS, WS_CLIENTS, WS_FRAMES, WS_SLOW_DISCONNECTS
from mdp.schema import SYMBOL_PATTERN, Candle
from mdp.streams import CANDLE_CHANNEL_PREFIX, TRADE_CHANNEL_PREFIX
from mdp.timeframes import Timeframe

log = logging.getLogger(__name__)

_TIMEFRAMES = "|".join(tf.value for tf in Timeframe)
CHANNEL_PATTERN = re.compile(
    rf"^{CANDLE_CHANNEL_PREFIX}(?P<symbol>{SYMBOL_PATTERN[1:-1]}):(?P<tf>{_TIMEFRAMES})$"
)
TRADE_CHANNEL_PATTERN = re.compile(rf"^{TRADE_CHANNEL_PREFIX}(?P<symbol>{SYMBOL_PATTERN[1:-1]})$")

type LatestCandle = Callable[[str, Timeframe], Awaitable[Candle | None]]


class ClientTooSlowError(Exception):
    """The client's queue overflowed; it has been cut off."""


@dataclass(frozen=True, slots=True)
class Delivery:
    """How a client wants a candle channel: by default, every snapshot as it comes."""

    closed_only: bool = False
    throttle_s: float = 0  # at most one open snapshot in this time; closing ones at once


EVERYTHING = Delivery()


@dataclass(eq=False)
class Client:
    queue: asyncio.Queue[str | None]
    channels: set[str] = field(default_factory=set)
    dropped: bool = False
    awaiting: set[str] = field(default_factory=set)  # subscribed, no live frame yet
    floors: dict[str, tuple[int, bool, int]] = field(default_factory=dict)  # snapshot versions

    deliveries: dict[str, Delivery] = field(default_factory=dict)  # where not the default
    held: dict[str, tuple[int, str]] = field(default_factory=dict)  # newest frame not yet due
    timers: dict[str, asyncio.TimerHandle] = field(default_factory=dict)

    def pace(self, channel: str, delivery: Delivery, frame: str, candle: dict[str, Any]) -> None:
        """Offer the frame now, later, or never, as the client asked."""
        time = candle["time"]
        if candle["closed"]:
            if channel in self.held and self.held[channel][0] <= time:
                del self.held[channel]  # the closing snapshot replaces it
            self.offer(frame)
        elif delivery.closed_only:
            return
        elif channel in self.timers:
            self.held[channel] = (time, frame)
        else:
            self.offer(frame)
            self._wait(channel, delivery)

    def _wait(self, channel: str, delivery: Delivery) -> None:
        self.timers[channel] = asyncio.get_running_loop().call_later(
            delivery.throttle_s, self._due, channel, delivery
        )

    def _due(self, channel: str, delivery: Delivery) -> None:
        del self.timers[channel]
        if channel in self.held:
            self.offer(self.held.pop(channel)[1])
            self._wait(channel, delivery)

    def forget(self, channel: str) -> None:
        """Drop what is kept for a channel, but not frames already queued."""
        self.awaiting.discard(channel)
        self.floors.pop(channel, None)
        self.deliveries.pop(channel, None)
        self.held.pop(channel, None)
        if timer := self.timers.pop(channel, None):
            timer.cancel()

    def offer(self, frame: str) -> None:
        if self.dropped:
            return
        try:
            self.queue.put_nowait(frame)
        except asyncio.QueueFull:
            self.dropped = True
            WS_SLOW_DISCONNECTS.inc()
            # Make room for the sentinel so the writer wakes up and closes.
            self.queue.get_nowait()
            self.queue.put_nowait(None)

    async def next_frame(self) -> str:
        frame = await self.queue.get()
        if frame is None:
            raise ClientTooSlowError
        return frame


class CandleHub:
    def __init__(
        self,
        redis: aioredis.Redis,
        *,
        client_queue_size: int = 256,
        latest: LatestCandle | None = None,
    ) -> None:
        self.clients = 0
        self._leaving: set[asyncio.Future[None]] = set()
        self._latest = latest
        self._redis = redis
        self._pubsub = redis.pubsub()
        self._queue_size = client_queue_size
        self._subscribers: dict[str, set[Client]] = {}
        self._lock = asyncio.Lock()
        self._active = asyncio.Event()  # set while at least one channel is subscribed
        self._reader: asyncio.Task[None] | None = None
        # Snapshot reads per channel: at most one running and one waiting.
        self._running: dict[str, asyncio.Task[Candle | None]] = {}
        self._waiting: dict[str, asyncio.Task[Candle | None]] = {}

    def channels(self) -> list[str]:
        return sorted(self._subscribers)

    async def start(self) -> None:
        self._reader = asyncio.create_task(self._read(), name="candle-hub-reader")

    async def stop(self) -> None:
        if self._reader is not None:
            self._reader.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reader
        for read in [*self._running.values(), *self._waiting.values()]:
            read.cancel()
        await asyncio.gather(*self._leaving, return_exceptions=True)
        await self._pubsub.aclose()

    def connect(self) -> Client:
        WS_CLIENTS.inc()
        self.clients += 1
        return Client(asyncio.Queue(self._queue_size))

    async def subscribe(
        self, client: Client, channel: str, delivery: Delivery = EVERYTHING
    ) -> None:
        """Again on a channel already held, it changes how that one is delivered."""
        async with self._lock:
            subscribers = self._subscribers.get(channel)
            if subscribers is None:
                await self._pubsub.subscribe(channel)
                subscribers = self._subscribers[channel] = set()
                self._active.set()
                WS_CHANNELS.set(len(self._subscribers))
            client.forget(channel)
            if delivery != EVERYTHING:
                client.deliveries[channel] = delivery
            subscribers.add(client)
            client.channels.add(channel)
            client.awaiting.add(channel)

    async def send_snapshot(self, client: Client, channel: str) -> None:
        """Queue the current candle, unless a live update has already overtaken it."""
        match = CHANNEL_PATTERN.fullmatch(channel)
        if self._latest is None or match is None:
            return
        tf = Timeframe(match["tf"])
        try:
            candle = await self._snapshot(channel, match["symbol"], tf)
        except Exception:  # the live feed works without it
            log.exception("reading the snapshot for %s failed", channel)
            return
        if channel not in client.awaiting:
            return
        client.awaiting.discard(channel)
        # A closed candle from an earlier bucket is history, not the current candle.
        if candle is None or (candle.closed and candle.time < tf.floor(time.time_ns() // 10**6)):
            return
        client.floors[channel] = (candle.time, candle.closed, candle.trades)
        client.offer(f'{{"channel":"{channel}","data":{candle.model_dump_json()}}}')

    async def _snapshot(self, channel: str, symbol: str, tf: Timeframe) -> Candle | None:
        """Read the current candle once for everyone who asks before the read starts.

        Joining a read already running could return a candle older than an
        update published before this client subscribed, so those wait for the next.
        """
        read = self._waiting.get(channel)
        if read is None:
            previous = self._running.get(channel)
            read = self._waiting[channel] = asyncio.create_task(
                self._read_after(previous, channel, symbol, tf)
            )
        return await asyncio.shield(read)  # one client leaving must not cancel the rest

    async def _read_after(
        self,
        previous: asyncio.Task[Candle | None] | None,
        channel: str,
        symbol: str,
        tf: Timeframe,
    ) -> Candle | None:
        if previous is not None:
            await asyncio.wait([previous])
        current = self._running[channel] = self._waiting.pop(channel)
        try:
            assert self._latest is not None
            return await self._latest(symbol, tf)
        finally:
            if self._running.get(channel) is current:
                del self._running[channel]

    async def unsubscribe(self, client: Client, channel: str) -> None:
        async with self._lock:
            client.channels.discard(channel)
            client.forget(channel)
            subscribers = self._subscribers.get(channel)
            if subscribers is None:
                return
            subscribers.discard(client)
            if not subscribers:
                del self._subscribers[channel]
                WS_CHANNELS.set(len(self._subscribers))
                if not self._subscribers:
                    self._active.clear()
                # A failure must not abort a disconnect half way; at worst the
                # channel stays subscribed in Redis and its frames go nowhere.
                try:
                    await self._pubsub.unsubscribe(channel)
                except RedisError as exc:
                    log.warning("could not unsubscribe %s: %r", channel, exc)

    async def leave(self, client: Client) -> None:
        """`disconnect` to its end, even when the caller is being cancelled."""
        task = asyncio.ensure_future(self.disconnect(client))
        self._leaving.add(task)
        task.add_done_callback(self._leaving.discard)
        await asyncio.shield(task)

    async def disconnect(self, client: Client) -> None:
        WS_CLIENTS.dec()
        self.clients -= 1
        for channel in list(client.channels):
            await self.unsubscribe(client, channel)

    async def _read(self) -> None:
        while True:
            # redis-py's reader returns at once while nothing is subscribed,
            # so wait for the first subscription instead of spinning.
            await self._active.wait()
            try:
                message = await self._pubsub.get_message(
                    ignore_subscribe_messages=True, timeout=1.0
                )
            except Exception:  # never let the one reader die: every live feed stops with it
                log.exception("reading the Redis subscription failed; retrying")
                await asyncio.sleep(1.0)
                continue
            if message is not None:
                self._dispatch(message)

    def _dispatch(self, message: dict[str, Any]) -> None:
        channel = _text(message["channel"])
        subscribers = self._subscribers.get(channel)
        if not subscribers:
            return
        # The payload is already JSON; splice it in rather than decode and
        # re-encode it once per update.
        data = _text(message["data"])
        frame = f'{{"channel":"{channel}","data":{data}}}'
        candle: dict[str, Any] | None = None
        for client in list(subscribers):
            client.awaiting.discard(channel)
            floor = client.floors.get(channel)
            delivery = client.deliveries.get(channel)
            if floor is None and delivery is None:
                client.offer(frame)
                WS_FRAMES.inc()
                continue
            # Decoded only until the client is past its snapshot, or if it is selective.
            candle = candle or json.loads(data)
            if floor is not None:
                # Closing may lower the count: the candle is rebuilt from the stored minutes.
                if (candle["time"], candle["closed"], candle["trades"]) < floor:
                    continue
                del client.floors[channel]
            if delivery is None:
                client.offer(frame)
            else:
                client.pace(channel, delivery, frame, candle)
            WS_FRAMES.inc()


def _text(value: bytes | str) -> str:
    return value.decode() if isinstance(value, bytes) else value
