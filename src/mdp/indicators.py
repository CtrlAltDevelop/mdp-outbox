"""Technical indicators over a series of candles, in ``Decimal`` like the candles.

Each takes its series oldest first and returns one value per candle, ``None``
until it has seen enough of them.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from decimal import Context, Decimal, localcontext
from itertools import pairwise

from mdp.schema import EXACT, Candle

type Series = list[Decimal | None]

MAX_PERIOD = 400
_SHOWN = Context(prec=16)  # significant digits in an answer
_WARM_UP = 5  # periods read before the first value asked for, so smoothed ones have settled


def sma(values: Sequence[Decimal], period: int) -> Series:
    out: Series = []
    total = Decimal(0)
    for i, value in enumerate(values):
        total += value
        if i >= period:
            total -= values[i - period]
        out.append(total / period if i + 1 >= period else None)
    return out


def _smoothed(values: Sequence[Decimal], period: int, weight: Decimal) -> Series:
    """Exponential smoothing that starts from the simple average of the first ``period``."""
    out: Series = [None] * min(period - 1, len(values))
    if len(values) < period:
        return out
    level = sum(values[:period], Decimal(0)) / period
    out.append(level)
    for value in values[period:]:
        level += (value - level) * weight
        out.append(level)
    return out


def ema(values: Sequence[Decimal], period: int) -> Series:
    return _smoothed(values, period, Decimal(2) / (period + 1))


def _wilder(values: Sequence[Decimal], period: int) -> Series:
    return _smoothed(values, period, Decimal(1) / period)


def rsi(closes: Sequence[Decimal], period: int) -> Series:
    changes = [b - a for a, b in pairwise(closes)]
    gains = _wilder([max(c, Decimal(0)) for c in changes], period)
    losses = _wilder([max(-c, Decimal(0)) for c in changes], period)
    out: Series = [None] if closes else []
    for gain, loss in zip(gains, losses, strict=True):
        if gain is None or loss is None:
            out.append(None)
        elif gain + loss == 0:
            out.append(Decimal(50))  # no movement either way
        else:
            out.append(100 * gain / (gain + loss))
    return out


def atr(candles: Sequence[Candle], period: int) -> Series:
    ranges = [c.high - c.low for c in candles[:1]]
    for previous, c in pairwise(candles):
        ranges.append(max(c.high, previous.close) - min(c.low, previous.close))
    return _wilder(ranges, period)


def _closes(candles: Sequence[Candle]) -> list[Decimal]:
    return [c.close for c in candles]


def _bollinger(candles: Sequence[Candle], period: int, width: int) -> dict[str, Series]:
    closes = _closes(candles)
    middle = sma(closes, period)
    upper: Series = []
    lower: Series = []
    for mean, square in zip(middle, sma([c * c for c in closes], period), strict=True):
        if mean is None or square is None:
            upper.append(None)
            lower.append(None)
        else:
            band = width * max(square - mean * mean, Decimal(0)).sqrt()
            upper.append(mean + band)
            lower.append(mean - band)
    return {"": middle, "upper": upper, "lower": lower}


def _macd(candles: Sequence[Candle], fast: int, slow: int, signal: int) -> dict[str, Series]:
    closes = _closes(candles)
    pairs = zip(ema(closes, fast), ema(closes, slow), strict=True)
    line: Series = [None if a is None or b is None else a - b for a, b in pairs]
    known = [v for v in line if v is not None]
    signals: Series = [None] * (len(line) - len(known)) + ema(known, signal)
    histogram: Series = [
        None if a is None or b is None else a - b for a, b in zip(line, signals, strict=True)
    ]
    return {"": line, "signal": signals, "histogram": histogram}


def _rolling_vwap(candles: Sequence[Candle], period: int) -> dict[str, Series]:
    quote = sma([c.quote_volume for c in candles], period)
    base = sma([c.volume for c in candles], period)
    return {"": [q / b if q is not None and b else None for q, b in zip(quote, base, strict=True)]}


@dataclass(frozen=True, slots=True)
class _Kind:
    defaults: tuple[int, ...]
    compute: Callable[..., dict[str, Series]]


KINDS: dict[str, _Kind] = {
    "sma": _Kind((20,), lambda c, n: {"": sma(_closes(c), n)}),
    "ema": _Kind((20,), lambda c, n: {"": ema(_closes(c), n)}),
    "rsi": _Kind((14,), lambda c, n: {"": rsi(_closes(c), n)}),
    "atr": _Kind((14,), lambda c, n: {"": atr(c, n)}),
    "vwap": _Kind((20,), _rolling_vwap),
    "bb": _Kind((20, 2), _bollinger),
    "macd": _Kind((12, 26, 9), _macd),
}


@dataclass(frozen=True, slots=True)
class Indicator:
    """``ema:50``, ``macd:12:26:9``, or a bare name for its usual settings."""

    name: str
    settings: tuple[int, ...]

    @classmethod
    def parse(cls, text: str) -> Indicator:
        name, *given = text.split(":")
        kind = KINDS.get(name)
        if kind is None:
            raise ValueError(f"unknown indicator {name!r}; there are {', '.join(KINDS)}")
        if len(given) > len(kind.defaults) or not all(
            g.isascii() and g.isdigit() and len(g) <= 3 and 1 <= int(g) <= MAX_PERIOD for g in given
        ):
            raise ValueError(f"bad settings in {text!r}: whole numbers from 1 to {MAX_PERIOD}")
        return cls(name, (*map(int, given), *kind.defaults[len(given) :]))

    @property
    def label(self) -> str:
        return ":".join([self.name, *map(str, self.settings)])

    @property
    def warm_up(self) -> int:
        return _WARM_UP * max(self.settings)

    def compute(self, candles: Sequence[Candle]) -> dict[str, Series]:
        """Series by label; a second line is ``bb:20:2:upper``."""
        with localcontext(EXACT):  # running sums must not drift
            lines = KINDS[self.name].compute(candles, *self.settings)
        return {
            f"{self.label}:{line}".rstrip(":"): [v if v is None else _SHOWN.plus(v) for v in series]
            for line, series in lines.items()
        }
