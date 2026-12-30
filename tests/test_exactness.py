"""Sums keep every digit the gate lets in: no rounding to Decimal's default 28."""

from __future__ import annotations

import random
from decimal import Decimal
from fractions import Fraction

from mdp.aggregator import Aggregator
from mdp.schema import Candle, roll_up
from mdp.storage import Store
from mdp.timeframes import TIMEFRAMES, Timeframe, to_ms
from tests.helpers import at, latest, trade

BIG = "1000000000000.123456789012345678"  # 31 digits, inside the accepted 38


def test_volumes_longer_than_28_digits_are_summed_exactly() -> None:
    trades = [trade(at(0, s), "3.000000000000000007", BIG, trade_id=s) for s in range(1, 4)]

    candles = latest(Aggregator().process(trades).candles)

    minute = candles[("BTC-USDT", Timeframe.M1, to_ms(at(0)))]
    assert str(minute.volume) == "3000000000000.370370367037037034"
    assert Fraction(minute.quote_volume) == 3 * Fraction("3.000000000000000007") * Fraction(BIG)
    assert minute.sell_volume == 0


async def test_the_stored_rollup_equals_the_in_memory_one(store: Store) -> None:
    minutes = [
        c
        for m in range(5)
        for c in Aggregator().process([trade(at(m, 1), "0.1", BIG, trade_id=m)]).candles
        if c.tf is Timeframe.M1
    ]
    closed = [c.model_copy(update={"closed": True}) for c in minutes]
    async with store.transaction() as tx:
        await tx.upsert_candles(closed)

    await store.rollup("BTC-USDT", Timeframe.M5, to_ms(at(0)), to_ms(at(5)))

    [five] = await store.get_candles("BTC-USDT", Timeframe.M5, to_ms(at(0)), to_ms(at(5)), 1)
    assert five == roll_up(Timeframe.M5, closed)
    assert str(five.volume) == "5000000000000.617283945061728390"


def test_batching_never_changes_a_candle() -> None:
    rng = random.Random(3)
    trades = [
        trade(at(0, i / 7), str(rng.randint(1, 10**6)), f"0.{rng.randint(1, 10**9)}", trade_id=i)
        for i in range(2_000)
    ]
    # Shuffled inside the allowed lateness, so every batch mixes minutes and orders.
    trades.sort(key=lambda t: t.ts_ms + rng.randint(0, 4_000))

    def build(size: int) -> dict[tuple[str, Timeframe, int], Candle]:
        agg = Aggregator()
        out: list[Candle] = []
        for i in range(0, len(trades), size):
            out += agg.process(trades[i : i + size]).candles
        return latest(out)

    one_by_one = build(1)
    assert {key[1] for key in one_by_one} == set(TIMEFRAMES)
    assert one_by_one == build(37) == build(1_000)
    assert sum(c.trades for k, c in one_by_one.items() if k[1] is Timeframe.D1) == len(trades)
    total = sum((t.qty for t in trades), Decimal(0))
    assert one_by_one[("BTC-USDT", Timeframe.D1, Timeframe.D1.floor(to_ms(at(0))))].volume == total
