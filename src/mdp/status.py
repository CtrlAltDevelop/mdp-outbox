"""``mdp status``: how far behind, and how incomplete, each symbol is."""

from __future__ import annotations

import json
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass

import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from mdp import dlq
from mdp.backfill import SETTLE_MS, contiguous
from mdp.normalizer import BAD_PAYLOAD, RejectReason
from mdp.sources.engine import symbol_lookup
from mdp.storage import Store
from mdp.streams import trades_stream
from mdp.timeframes import BASE_TIMEFRAME, from_ms

GROUP = "aggregator"


@dataclass(frozen=True, slots=True)
class SymbolStatus:
    symbol: str
    watermark: int | None  # as last checkpointed
    lag: int | None  # stream entries not yet delivered
    pending: int | None  # delivered, not acknowledged
    missing_minutes: int
    gaps: int
    dead_letters: dict[str, int]


@dataclass(frozen=True, slots=True)
class Report:
    symbols: list[SymbolStatus]
    other_dead_letters: dict[str, dict[str, int]]  # symbols this deployment does not serve


def _symbol_of(entry: dlq.Entry, known: dict[str, str]) -> str:
    name: object = None
    if entry.reason == RejectReason.UNKNOWN_SYMBOL.value:
        name = entry.detail
    else:
        try:
            item = json.loads(entry.payload)
            item = item.get("data", item)
            item = item[0] if isinstance(item, list) else item
            name = (
                item.get("symbol") or item.get("s") or item.get("product_id") or item.get("instId")
            )
        except BAD_PAYLOAD:
            pass
    return known.get(name, name) if isinstance(name, str) and name else "unknown"


async def _stream_position(redis: aioredis.Redis, symbol: str) -> tuple[int | None, int | None]:
    try:
        groups = await redis.xinfo_groups(trades_stream(symbol))
    except ResponseError:  # no such stream yet
        return None, None
    for info in groups:
        if info["name"] in (GROUP, GROUP.encode()):
            return info.get("lag"), info["pending"]
    return None, None


async def collect(
    redis: aioredis.Redis,
    store: Store,
    symbols: Sequence[str],
    *,
    lookback_ms: int,
    aliases: Mapping[str, str] | None = None,
) -> Report:
    dead: dict[str, Counter[str]] = {}
    ours = {(aliases or {}).get(s, s): s for s in symbols}
    known = symbol_lookup(symbols)
    known |= {theirs: ours[s] for theirs, s in symbol_lookup(list(ours)).items()}
    async for entry in dlq.scan(redis):
        dead.setdefault(_symbol_of(entry, known), Counter())[entry.reason] += 1

    states = await store.load_states(symbols)
    out: list[SymbolStatus] = []
    for symbol in symbols:
        state = states.get(symbol)
        watermark = state["watermark"] if state else None
        settled = BASE_TIMEFRAME.floor(
            watermark if watermark is not None else time.time_ns() // 1_000_000 - SETTLE_MS
        )
        missing = await store.missing_minutes(symbol, settled - lookback_ms, settled)
        lag, pending = await _stream_position(redis, symbol)
        out.append(
            SymbolStatus(
                symbol,
                watermark,
                lag,
                pending,
                len(missing),
                len(contiguous(missing)),
                dict(dead.pop(symbol, {})),
            )
        )
    return Report(out, {name: dict(counts) for name, counts in dead.items()})


def problems(
    report: Report, *, now_ms: int, max_age_ms: int, max_lag: int, max_missing: int | None
) -> list[str]:
    """What is over its limit, a line each."""
    found: list[str] = []
    for s in report.symbols:
        if s.watermark is None:
            found.append(f"{s.symbol}: nothing aggregated yet")
        elif now_ms - s.watermark > max_age_ms:
            found.append(f"{s.symbol}: {(now_ms - s.watermark) // 1000}s behind")
        if (s.lag or 0) > max_lag:
            found.append(f"{s.symbol}: {s.lag} stream entries unread")
        if max_missing is not None and s.missing_minutes > max_missing:
            found.append(f"{s.symbol}: {s.missing_minutes} minutes missing")
    return found


def to_json(report: Report) -> str:
    return json.dumps(asdict(report))


def _counts(counts: dict[str, int]) -> str:
    return " ".join(f"{reason}={n}" for reason, n in sorted(counts.items())) or "none"


def render(report: Report, *, now_ms: int) -> str:
    lines: list[str] = []
    for s in report.symbols:
        watermark = "none"
        if s.watermark is not None:
            age = (now_ms - s.watermark) // 1000
            watermark = f"{from_ms(s.watermark).isoformat()} ({age}s ago)"
        lines += [
            s.symbol,
            f"  watermark     {watermark}",
            f"  stream lag    {'?' if s.lag is None else s.lag}"
            f" (pending {'?' if s.pending is None else s.pending})",
            f"  gaps          {s.missing_minutes} min in {s.gaps} gaps",
            f"  dead letters  {_counts(s.dead_letters)}",
        ]
    if report.other_dead_letters:
        lines.append("dead letters for other symbols")
        lines += [
            f"  {name}: {_counts(counts)}"
            for name, counts in sorted(report.other_dead_letters.items())
        ]
    return "\n".join(lines)
