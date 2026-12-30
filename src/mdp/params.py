"""What the REST routers share: parameters validated and bounded, and conditional answers."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Coroutine
from datetime import UTC, datetime
from typing import Any, Protocol

from fastapi import HTTPException, Request
from fastapi.responses import Response
from fastapi.routing import APIRoute

from mdp.storage import CandleReader
from mdp.timeframes import BASE_TIMEFRAME, TIMEFRAMES, Timeframe, from_ms, to_ms

EARLIEST_MS = to_ms(datetime.min.replace(tzinfo=UTC))
LATEST_MS = to_ms(datetime.max.replace(tzinfo=UTC))
DAY_MS = Timeframe.D1.ms
_UNITS = {"m": 60_000, "h": 3_600_000, "d": DAY_MS, "w": 7 * DAY_MS}
_INTERVAL = re.compile(r"([1-9][0-9]{0,4})([mhdw])")
_FIRST_MONDAY_MS = 4 * DAY_MS  # 1970-01-05


class Backend(CandleReader, Protocol):
    async def ping(self) -> None: ...
    async def missing_minutes(self, symbol: str, start_ms: int, end_ms: int) -> list[int]: ...


class ConditionalRoute(APIRoute):
    """Tags every answer with an ``ETag``; a client that still has it gets an empty 304."""

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handle = super().get_route_handler()

        async def tagged(request: Request) -> Response:
            response = await handle(request)
            if response.status_code != 200 or not response.body:
                return response
            # Weak: compression may still change the bytes.
            tag = f'W/"{hashlib.blake2b(response.body, digest_size=16).hexdigest()}"'
            known = request.headers.get("if-none-match", "")
            if known.strip() == "*" or tag in (t.strip() for t in known.split(",")):
                return Response(status_code=304, headers={"ETag": tag})
            response.headers["ETag"] = tag
            return response

        return tagged


def now_ms() -> int:
    return to_ms(datetime.now(UTC))


def parse_time(value: str) -> int:
    """Epoch milliseconds, or an ISO 8601 timestamp (UTC unless it says otherwise)."""
    try:
        if value.lstrip("-").isdigit():
            ms = int(value)
        else:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            ms = to_ms(parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC))
        from_ms(ms)  # out of datetime's range: refuse it here, not as a 500 later
    except (ValueError, OverflowError):
        raise HTTPException(422, f"not a timestamp: {value!r}") from None
    return ms


def parse_interval(value: str, *, name: str, longest_ms: int) -> int:
    """``3m``, ``6h``, ``2d`` or ``1w`` as milliseconds."""
    match = _INTERVAL.fullmatch(value)
    ms = int(match[1]) * _UNITS[match[2]] if match else 0
    if not 0 < ms <= longest_ms:
        raise HTTPException(
            422, f"`{name}` must be like 3m, 6h or 1w, at most {longest_ms // DAY_MS}d: {value!r}"
        )
    return ms


def known_symbol(request: Request, symbol: str) -> str:
    known: frozenset[str] = request.app.state.symbols
    if symbol not in known:
        raise HTTPException(404, f"unknown symbol {symbol!r}; serving {sorted(known)}")
    return symbol


def time_range(
    start: str | None, end: str | None, *, default_ms: int, longest_ms: int
) -> tuple[int, int]:
    """``from`` and ``to``: up to now, and ``default_ms`` long, unless they say otherwise."""
    end_ms = parse_time(end) if end else now_ms()
    start_ms = parse_time(start) if start else max(end_ms - default_ms, EARLIEST_MS)
    if start_ms >= end_ms:
        raise HTTPException(422, "`from` must be before `to`")
    if end_ms - start_ms > longest_ms:
        raise HTTPException(422, f"the range is limited to {longest_ms // DAY_MS} days")
    return start_ms, end_ms


def origin_of(interval_ms: int) -> int:
    """What buckets of this width are counted from: the epoch, or a Monday for whole weeks."""
    return _FIRST_MONDAY_MS if interval_ms % (7 * DAY_MS) == 0 else 0


def coarsest(*multiples: int) -> Timeframe:
    """The largest stored timeframe that divides all of these: the fewest rows to read."""
    return next(
        (tf for tf in reversed(TIMEFRAMES) if all(m % tf.ms == 0 for m in multiples)),
        BASE_TIMEFRAME,
    )
