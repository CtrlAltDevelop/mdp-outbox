"""The two shapes that cross process boundaries: a normalized trade and a candle.

Prices and quantities are ``Decimal`` in memory and fixed-point strings on the
wire. A float cannot hold 0.1 exactly, and a volume summed from thousands of
floats drifts away from the exchange's own figure; strings keep every digit the
source sent.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from functools import cached_property
from typing import Annotated

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    PlainSerializer,
    computed_field,
    field_validator,
)

from mdp.timeframes import Timeframe, to_ms

# "12.5", never "1.25E+1": clients parse these with double.parse / parseFloat,
# and a fixed-point string is what every one of them handles.
DecimalStr = Annotated[Decimal, PlainSerializer(lambda d: format(d, "f"), return_type=str)]
# Sized like numeric(38,18): far beyond any real price or size, and small enough that the
# database can never refuse a value this gate let through (which would stall the aggregator).
PositiveDecimal = Annotated[
    DecimalStr, Field(gt=0, allow_inf_nan=False, max_digits=38, decimal_places=18)
]

SYMBOL_PATTERN = r"^[A-Z0-9]+-[A-Z0-9]+$"


class Side(StrEnum):
    """The taker's side: who crossed the spread."""

    BUY = "buy"
    SELL = "sell"


class Trade(BaseModel):
    model_config = ConfigDict(frozen=True)

    source: str = Field(min_length=1)
    symbol: str = Field(pattern=SYMBOL_PATTERN)
    trade_id: str = Field(min_length=1)
    price: PositiveDecimal
    qty: PositiveDecimal
    side: Side
    ts_exchange: AwareDatetime
    ts_ingested: AwareDatetime

    @field_validator("ts_exchange", "ts_ingested")
    @classmethod
    def _as_utc(cls, value: datetime) -> datetime:
        return value.astimezone(UTC)

    @property
    def key(self) -> tuple[str, str, str]:
        """Identity for deduplication: venues number trades per source and symbol."""
        return (self.source, self.symbol, self.trade_id)

    @cached_property
    def ts_ms(self) -> int:
        """Event time in epoch milliseconds, computed once: the aggregator asks often."""
        return to_ms(self.ts_exchange)


class Candle(BaseModel):
    """One OHLCV bucket.

    ``time`` is the bucket's open time in epoch milliseconds, the field name and
    unit ``ohlcv_chart``'s ``KLineEntity.fromJson`` reads. ``closed`` turns true
    once the watermark has passed the bucket's end; before that the candle is a
    live snapshot that later updates replace.
    """

    model_config = ConfigDict(frozen=True)

    symbol: str
    tf: Timeframe
    time: int
    open: DecimalStr
    high: DecimalStr
    low: DecimalStr
    close: DecimalStr
    volume: DecimalStr
    quote_volume: DecimalStr
    # The part of ``volume`` whose taker bought; None when the source cannot say.
    buy_volume: DecimalStr | None = None
    trades: int
    closed: bool

    @computed_field  # type: ignore[prop-decorator]
    @property
    def sell_volume(self) -> DecimalStr | None:
        return None if self.buy_volume is None else self.volume - self.buy_volume

    @computed_field  # type: ignore[prop-decorator]
    @property
    def vwap(self) -> DecimalStr | None:
        """Volume-weighted average price; None for a candle with no volume (a filled one)."""
        return self.quote_volume / self.volume if self.volume else None

    @property
    def key(self) -> tuple[str, Timeframe, int]:
        return (self.symbol, self.tf, self.time)


def roll_up(tf: Timeframe, minutes: Sequence[Candle]) -> Candle:
    """The closed ``tf`` candle made of these 1m candles: one bucket, oldest first."""
    buys = [c.buy_volume for c in minutes if c.buy_volume is not None]
    return Candle(
        symbol=minutes[0].symbol,
        tf=tf,
        time=tf.floor(minutes[0].time),
        open=minutes[0].open,
        high=max(c.high for c in minutes),
        low=min(c.low for c in minutes),
        close=minutes[-1].close,
        volume=sum((c.volume for c in minutes), Decimal(0)),
        quote_volume=sum((c.quote_volume for c in minutes), Decimal(0)),
        # A split over only some of the minutes would understate both sides.
        buy_volume=sum(buys, Decimal(0)) if len(buys) == len(minutes) else None,
        trades=sum(c.trades for c in minutes),
        closed=True,
    )
