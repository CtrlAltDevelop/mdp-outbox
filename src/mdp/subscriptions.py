"""What a live client may ask for, over WebSocket or as server-sent events."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from mdp.hub import CHANNEL_PATTERN, TRADE_CHANNEL_PATTERN, Delivery
from mdp.streams import CANDLE_CHANNEL_PREFIX, TRADE_CHANNEL_PREFIX

MAX_HISTORY = 5_000  # candles one request may ask for, over all its channels
_THROTTLE_MS = range(100, 60_001)
_NO_OPTIONS = Delivery()


class RefusedError(ValueError):
    """The request cannot be served; the message says why."""


@dataclass(frozen=True, slots=True)
class Subscription:
    channels: tuple[str, ...]
    delivery: Delivery = _NO_OPTIONS
    history: int = 0


def expand(channel: object, known: frozenset[str]) -> list[str]:
    """The channel itself, or one per symbol for ``candles:*:1m`` and ``trades:*``."""
    if not isinstance(channel, str):
        raise RefusedError("unknown channel")
    for prefix in (CANDLE_CHANNEL_PREFIX, TRADE_CHANNEL_PREFIX):
        if channel.startswith(f"{prefix}*"):
            rest = channel.removeprefix(f"{prefix}*")
            return [name for s in sorted(known) for name in expand(f"{prefix}{s}{rest}", known)]
    match = CHANNEL_PATTERN.fullmatch(channel) or TRADE_CHANNEL_PATTERN.fullmatch(channel)
    if match is None or match["symbol"] not in known:
        raise RefusedError("unknown channel")
    return [channel]


def expand_all(channels: Sequence[object], known: frozenset[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(name for c in channels for name in expand(c, known)))


def _whole(request: dict[str, Any], name: str, allowed: range) -> int:
    value = request.get(name, 0)
    if value == 0 and value is not False:
        return 0
    if type(value) is not int or value not in allowed:
        raise RefusedError(f"`{name}` must be from {allowed[0]} to {allowed[-1]}")
    return value


def parse_subscription(
    request: dict[str, Any], channels: Sequence[object], known: frozenset[str]
) -> Subscription:
    closed_only = request.get("closed_only", False)
    if not isinstance(closed_only, bool):
        raise RefusedError("`closed_only` must be true or false")
    throttle_ms = _whole(request, "throttle_ms", _THROTTLE_MS)
    names = expand_all(channels, known)
    history = _whole(request, "history", range(1, MAX_HISTORY + 1))
    if history * len(names) > MAX_HISTORY:
        raise RefusedError(f"`history` is limited to {MAX_HISTORY} candles over all channels")
    if (closed_only or throttle_ms or history) and any(
        name.startswith(TRADE_CHANNEL_PREFIX) for name in names
    ):
        raise RefusedError("`closed_only`, `throttle_ms` and `history` are for candles")
    return Subscription(names, Delivery(closed_only, throttle_ms / 1_000), history)
