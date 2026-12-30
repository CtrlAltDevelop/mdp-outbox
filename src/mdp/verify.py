"""``mdp verify``: do the higher candles still say what their 1m candles say?

They are written together, so a difference means something else wrote to the
table, or a version before 0.5 was stopped half way through a repair.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass

from mdp.backfill import SPAN_MS
from mdp.schema import Candle
from mdp.storage import Store
from mdp.timeframes import BASE_TIMEFRAME, TIMEFRAMES, Timeframe

_FIELDS = ("open", "high", "low", "close", "volume", "quote_volume", "buy_volume", "trades")


@dataclass(frozen=True, slots=True)
class Difference:
    symbol: str
    tf: Timeframe
    time: int
    problem: str  # which fields differ, or "missing"


def _compare(stored: Candle | None, made: Candle) -> str:
    if stored is None:
        return "missing"
    return ", ".join(f for f in _FIELDS if getattr(stored, f) != getattr(made, f))


async def differences(
    store: Store, symbol: str, start_ms: int, end_ms: int
) -> AsyncIterator[list[Difference]]:
    """Closed higher candles that do not follow from the stored minutes, a week at a time.

    One whose minutes are all gone is left alone: there is nothing to judge it by.
    """
    start_ms -= start_ms % Timeframe.D1.ms
    for span in range(start_ms, end_ms, SPAN_MS):
        found: list[Difference] = []
        for tf in TIMEFRAMES[1:]:
            stop = tf.floor(min(span + SPAN_MS, end_ms))
            made = await store.resample(
                symbol, BASE_TIMEFRAME, tf.ms, origin_ms=0, start_ms=span, end_ms=stop
            )
            rows = await store.get_candles(symbol, tf, span, stop, SPAN_MS // tf.ms)
            stored = {c.time: c for c in rows if c.closed}
            found += [
                Difference(symbol, tf, bar.time, problem)
                for bar in made
                if (problem := _compare(stored.get(bar.time), bar))
            ]
        yield found


async def fix(store: Store, found: list[Difference]) -> None:
    async with store.transaction() as tx:
        await tx.lock_symbols(sorted({d.symbol for d in found}))
        for d in found:
            await tx.rollup(d.symbol, d.tf, d.time, d.time + d.tf.ms)
