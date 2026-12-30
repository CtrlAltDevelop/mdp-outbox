"""Indicators against values worked out by hand or from their definition."""

from __future__ import annotations

from decimal import Decimal
from fractions import Fraction

import pytest

from mdp.indicators import Indicator
from mdp.schema import Candle
from tests.test_store import candle


def series(*closes: int) -> list[Candle]:
    return [
        candle(i, o=str(c), h=str(c + 1), lo=str(c - 1), c=str(c), volume="1")
        for i, c in enumerate(closes)
    ]


def values(name: str, candles: list[Candle]) -> dict[str, list[float | None]]:
    lines = Indicator.parse(name).compute(candles)
    return {k: [None if v is None else round(float(v), 6) for v in s] for k, s in lines.items()}


def test_sma_and_ema() -> None:
    candles = series(1, 2, 3, 4, 10)
    assert values("sma:3", candles) == {"sma:3": [None, None, 2, 3, round(17 / 3, 6)]}
    # Starts from the simple average 2, then moves half way to each close.
    assert values("ema:3", candles) == {"ema:3": [None, None, 2, 3, 6.5]}


def test_rsi_uses_wilders_smoothing() -> None:
    # Changes +2 -1 +1 0; averages of the first two: gain 1, loss 0.5; then smoothed.
    assert values("rsi:2", series(10, 12, 11, 12, 12))["rsi:2"] == [
        None,
        None,
        round(100 / 1.5, 6),
        80,
        80,
    ]
    assert values("rsi:2", series(5, 5, 5))["rsi:2"] == [None, None, 50]


def test_atr_counts_the_jump_between_candles() -> None:
    assert values("atr:2", series(10, 20, 20))["atr:2"] == [None, 6.5, 4.25]


def test_bollinger_bands_are_deviations_around_the_average() -> None:
    lines = values("bb:4:2", series(2, 4, 4, 6))
    assert lines["bb:4:2"][-1] == 4
    assert lines["bb:4:2:upper"][-1] == round(4 + 2 * 2**0.5, 6)
    assert lines["bb:4:2:lower"][-1] == round(4 - 2 * 2**0.5, 6)


def test_macd_is_the_gap_between_two_averages() -> None:
    lines = values("macd:2:3:2", series(1, 2, 3, 4, 5))
    assert lines["macd:2:3:2"] == [None, None, 0.5, 0.5, 0.5]
    assert lines["macd:2:3:2:signal"] == [None, None, None, 0.5, 0.5]
    assert lines["macd:2:3:2:histogram"] == [None, None, None, 0, 0]


def test_rolling_vwap_weighs_by_volume() -> None:
    candles = [candle(0, c="100", volume="1"), candle(1, c="110", volume="3")]
    assert values("vwap:2", candles)["vwap:2"] == [None, 107.5]


def test_long_series_do_not_drift() -> None:
    closes = [Decimal("0.1") * (i % 7) + Decimal("1e-17") * i + 200 for i in range(2_000)]
    candles = [candle(0).model_copy(update={"close": c}) for c in closes]
    exact = sum(map(Fraction, closes[-30:]), Fraction(0)) / 30
    [got] = [s[-1] for s in Indicator.parse("sma:30").compute(candles).values()]
    assert got is not None
    assert abs(Fraction(got) - exact) < Fraction(1, 10**12)


@pytest.mark.parametrize("name", ["", "sma:0", "sma:401", "sma:-1", "sma:2:3", "nope", "sma:²"])
def test_unknown_names_and_settings_are_refused(name: str) -> None:
    with pytest.raises(ValueError, match=r"unknown indicator|bad settings"):
        Indicator.parse(name)
