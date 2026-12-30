"""The ingest service: one source, through the normalizer, into Redis.

Reading and writing run as two tasks joined by a bounded queue. The reader
never waits on Redis, and the writer drains whatever has queued up since its
last round trip into one pipelined batch — small batches when the feed is quiet
(low latency), large ones under load (high throughput), with no timer to tune.
If Redis stalls long enough to fill the queue, the reader blocks and the
source's own buffering takes over: backpressure instead of unbounded memory.

A source that keeps its messages until they are acknowledged has them acknowledged
only after the write, so a crash loses none of what was queued.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass

import redis.asyncio as aioredis

from mdp.metrics import DEAD_LETTERS, DUPLICATES, TRADES_INGESTED
from mdp.normalizer import Normalizer, Rejected, SourceEvent
from mdp.schema import Trade
from mdp.sources import AcknowledgedSource, TradeSource
from mdp.streams import DLQ_STREAM, dead_letter, encode_trade, trades_stream

log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _Token:
    """Follows a message's events through the queue; acknowledged when it comes out."""

    value: str


type _Queued = Trade | Rejected | _Token | None


class IngestService:
    def __init__(
        self,
        source: TradeSource,
        normalizer: Normalizer,
        redis: aioredis.Redis,
        *,
        stream_maxlen: int = 1_000_000,
        dlq_maxlen: int = 100_000,
        batch_size: int = 500,
        queue_size: int = 10_000,
    ) -> None:
        self._source = source
        self._normalizer = normalizer
        self._redis = redis
        self._stream_maxlen = stream_maxlen
        self._dlq_maxlen = dlq_maxlen
        self._batch_size = batch_size
        self._queue: asyncio.Queue[_Queued] = asyncio.Queue(queue_size)
        self._reader: asyncio.Task[None] | None = None
        self._stopping = False

    async def run(self) -> None:
        """Run until the source ends (replay), `stop` is called, or the task is cancelled."""
        async with asyncio.TaskGroup() as group:
            self._reader = group.create_task(self._read_to_the_end())
            group.create_task(self._write())

    def stop(self) -> None:
        """Read no more; `run` returns once everything already read is written."""
        self._stopping = True
        if self._reader is not None:
            self._reader.cancel()

    async def _read_to_the_end(self) -> None:
        try:
            await self._read()
        except asyncio.CancelledError:
            if not self._stopping:
                raise
        await self._queue.put(None)  # flush and stop

    async def _read(self) -> None:
        if isinstance(self._source, AcknowledgedSource):
            async for events, token in self._source.deliveries():
                for event in events:
                    await self._admit(event)
                await self._queue.put(_Token(token))
        else:
            async for event in self._source.events():
                await self._admit(event)

    async def _admit(self, event: SourceEvent) -> None:
        admitted = event if isinstance(event, Rejected) else self._normalizer.admit(event)
        if admitted is None:
            DUPLICATES.labels("ingest").inc()
        else:
            await self._queue.put(admitted)

    async def _write(self) -> None:
        done = False
        while not done:
            batch = [await self._queue.get()]
            while len(batch) < self._batch_size and not self._queue.empty():
                batch.append(self._queue.get_nowait())
            if batch[-1] is None:
                batch.pop()
                done = True
            if batch:
                await self._send(batch)

    async def _send(self, batch: list[_Queued]) -> None:
        pipe = self._redis.pipeline(transaction=False)
        for item in batch:
            if isinstance(item, Trade):
                TRADES_INGESTED.labels(item.source, item.symbol).inc()
                # MAXLEN ~ trims in whole macro-nodes: cheap, and the stream
                # only has to cover how far the aggregator can fall behind.
                pipe.xadd(
                    trades_stream(item.symbol),
                    encode_trade(item),  # type: ignore[arg-type]
                    maxlen=self._stream_maxlen,
                    approximate=True,
                )
            elif isinstance(item, Rejected):
                log.warning("rejected %s trade: %s %s", item.source, item.reason, item.detail)
                DEAD_LETTERS.labels("ingest", item.reason.value).inc()
                pipe.xadd(
                    DLQ_STREAM,
                    dead_letter(item, "ingest"),  # type: ignore[arg-type]
                    maxlen=self._dlq_maxlen,
                    approximate=True,
                )
        await pipe.execute()
        tokens = [item.value for item in batch if isinstance(item, _Token)]
        if tokens and isinstance(self._source, AcknowledgedSource):
            await self._source.acknowledge(tokens)
