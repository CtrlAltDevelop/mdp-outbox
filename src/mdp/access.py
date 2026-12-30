"""Who may call the API, and how often."""

from __future__ import annotations

import hmac
import logging
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Annotated

import redis.asyncio as aioredis
from fastapi import HTTPException, Request, Security
from fastapi.security import APIKeyHeader
from redis.exceptions import RedisError

from mdp.metrics import API_CLIENT_REQUESTS, RATE_LIMITED

log = logging.getLogger(__name__)

API_KEY_HEADER = "X-API-Key"
WINDOW_S = 60
_api_key_header = APIKeyHeader(name=API_KEY_HEADER, auto_error=False)


@dataclass(frozen=True, slots=True)
class Access:
    keys: Mapping[str, str] = field(default_factory=dict)  # name to key; empty means open
    rate_limit: int = 0  # REST requests a minute per client; 0 means no limit
    ws_origins: frozenset[str] = frozenset()  # browser origins; empty means any
    ws_max_clients: int = 0  # 0 means no limit

    def client(self, given: object) -> str | None:
        """The name of the key given, or ``None`` if it is not one of ours."""
        if not isinstance(given, str):
            return None
        raw = given.encode(errors="surrogatepass")
        # Every key is compared, in constant time, so response times leak neither.
        found = [n for n, key in self.keys.items() if hmac.compare_digest(raw, key.encode())]
        return found[0] if found else None


async def authorize(
    request: Request, given: Annotated[str | None, Security(_api_key_header)] = None
) -> None:
    """The key first, so nobody can use up a client's allowance without it."""
    access: Access = request.app.state.access
    caller = f"ip:{request.client.host if request.client else ''}"
    if access.keys:
        name = access.client(given)
        if name is None:
            raise HTTPException(401, "missing or wrong API key")
        API_CLIENT_REQUESTS.labels(name).inc()
        caller = f"key:{name}"
    if access.rate_limit:
        await _count(request.app.state.redis, caller, access.rate_limit)


async def _count(redis: aioredis.Redis, caller: str, limit: int) -> None:
    """A fixed window in Redis, so every API process shares the count."""
    window, passed = divmod(int(time.time()), WINDOW_S)
    key = f"mdp:rate:{caller}:{window}"
    try:
        async with redis.pipeline(transaction=True) as pipe:
            pipe.incr(key)
            pipe.expire(key, 2 * WINDOW_S)
            used, _ = await pipe.execute()
    except RedisError as exc:  # history does not need Redis, so it is still served
        log.warning("not limiting requests: %r", exc)
        return
    if used > limit:
        RATE_LIMITED.inc()
        raise HTTPException(
            429,
            f"more than {limit} requests a minute",
            headers={"Retry-After": str(WINDOW_S - passed), "X-RateLimit-Limit": str(limit)},
        )
