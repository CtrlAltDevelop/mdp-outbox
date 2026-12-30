"""``mdp webhook``: closed candles, from the ``mdp:candles`` stream to an HTTP endpoint.

At least once and in order: a batch is acknowledged only after the endpoint
answered 2xx, and until then it is sent again, ever more slowly. What was being
sent when the process died is sent again by the next one. A receiver tells
repeats by ``(symbol, tf, time)``.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time
from collections.abc import Awaitable, Callable, Collection
from typing import cast

import httpx
import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from mdp.metrics import WEBHOOK_DELIVERIES
from mdp.streams import CANDLES_STREAM
from mdp.timeframes import Timeframe

log = logging.getLogger(__name__)

GROUP = "webhook"
_CONSUMER = "webhook-1"
_LONGEST_WAIT_S = 60.0
_BLOCK_MS = 1_000  # well under redis-py's 5 s socket timeout, which would end a quiet wait


def sign(secret: str, timestamp: str, body: bytes) -> str:
    """HMAC-SHA256 over ``{timestamp}.{body}``, so that neither can be swapped or replayed."""
    message = timestamp.encode() + b"." + body
    return "sha256=" + hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()


class WebhookService:
    def __init__(
        self,
        redis: aioredis.Redis,
        http: httpx.AsyncClient,
        url: str,
        *,
        secret: str = "",
        timeframes: Collection[Timeframe] = (),
        batch_size: int = 100,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._redis = redis
        self._http = http
        self._url = url
        self._secret = secret
        self._timeframes = {tf.value for tf in timeframes}  # empty: all
        self._batch_size = batch_size
        self._sleep = sleep
        self._cursor = "0"  # what a previous process left unacknowledged comes first

    async def start(self) -> None:
        try:
            await self._redis.xgroup_create(CANDLES_STREAM, GROUP, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def run(self) -> None:
        await self.start()
        while True:
            await self.poll(_BLOCK_MS)

    async def poll(self, block_ms: int | None = None) -> int:
        """Deliver one batch; return how many entries it held."""
        reply = cast(
            "list[tuple[bytes, list[tuple[bytes, dict[bytes, bytes] | None]]]] | None",
            await self._redis.xreadgroup(
                GROUP,
                _CONSUMER,
                {CANDLES_STREAM: self._cursor},
                count=self._batch_size,
                block=block_ms if self._cursor == ">" else None,
            ),
        )
        entries = [entry for _, batch in reply or [] for entry in batch]
        if not entries:
            self._cursor = ">"
            return 0
        candles = [fields[b"data"].decode() for _, fields in entries if fields]
        if self._timeframes:
            candles = [c for c in candles if json.loads(c)["tf"] in self._timeframes]
        if candles:
            await self._deliver(f'{{"candles":[{",".join(candles)}]}}'.encode())
        await self._redis.xack(CANDLES_STREAM, GROUP, *(i for i, _ in entries))
        return len(entries)

    async def _deliver(self, body: bytes) -> None:
        wait = 1.0
        while True:
            timestamp = str(int(time.time()))
            headers = {"Content-Type": "application/json", "X-MDP-Timestamp": timestamp}
            if self._secret:
                headers["X-MDP-Signature"] = sign(self._secret, timestamp, body)
            try:
                response = await self._http.post(self._url, content=body, headers=headers)
                if response.is_success:
                    WEBHOOK_DELIVERIES.labels("ok").inc()
                    return
                problem = f"HTTP {response.status_code}"
            except httpx.HTTPError as exc:
                problem = type(exc).__name__
            WEBHOOK_DELIVERIES.labels("failed").inc()
            # Not the URL: it may carry a token.
            log.warning("the webhook endpoint failed (%s), again in %.0fs", problem, wait)
            await self._sleep(wait)
            wait = min(wait * 2, _LONGEST_WAIT_S)
