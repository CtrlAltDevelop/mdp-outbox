"""``fill=flat``: a continuous series for a chart, made at read time.

Storage stays gap-aware (ADR 0005). Only buckets with a real candle on both
sides are filled, so a feed that is down now still shows as a series that stops.
"""

from __future__ import annotations

from collections.abc import Sequence
from decimal import Decimal

from mdp.schema import Candle
from mdp.timeframes import Timeframe


def _flat(previous: Candle, time: int) -> Candle:
    price, nothing = previous.close, Decimal(0)
    return Candle(
        symbol=previous.symbol,
        tf=previous.tf,
        time=time,
        open=price,
        high=price,
        low=price,
        close=price,
        volume=nothing,
        quote_volume=nothing,
        buy_volume=nothing,
        trades=0,
        closed=True,
    )


def fill_flat(
    rows: Sequence[Candle],
    tf: Timeframe,
    *,
    start_ms: int,
    end_ms: int,
    limit: int,
    previous: Candle | None,
    newest: Candle | None,
) -> tuple[list[Candle], list[int]]:
    """``rows`` with the holes filled, and the times that were made up.

    ``previous`` is the last real candle before ``start_ms`` and ``newest`` the
    last one stored at all: nothing is filled before the one or after the other.
    """
    if newest is None or (previous is None and not rows):
        return [], []
    real = {c.time: c for c in rows}
    time = rows[0].time if previous is None else tf.floor(start_ms + tf.ms - 1)
    stop = min(end_ms, newest.time + 1)
    out: list[Candle] = []
    filled: list[int] = []
    last = previous
    while time < stop and len(out) < limit:
        candle = real.get(time)
        if candle is None:
            assert last is not None  # the first bucket is real when there is no previous
            candle = _flat(last, time)
            filled.append(time)
        out.append(candle)
        last = candle
        time += tf.ms
    return out, filled
