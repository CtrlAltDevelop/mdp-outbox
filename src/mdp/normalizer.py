"""The gate every trade passes before it is written to a stream.

Adapters turn a source's wire format into ``Trade`` objects; the normalizer
decides which of those the pipeline accepts. Anything it refuses becomes a
``Rejected`` record carrying the original payload, so the dead-letter queue
holds enough to replay or debug it later.

Deduplication here is a cheap first line, not the guarantee: a reconnecting
WebSocket replays the last few trades, and dropping them before Redis saves a
round trip. The durable guarantee is the ``(source, symbol, trade_id)`` key
in the trade log, which the aggregator checks inside its database transaction.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Any

from pydantic import ValidationError

from mdp.schema import Trade


class RejectReason(StrEnum):
    MALFORMED = "malformed"  # could not be decoded into a trade at all
    UNKNOWN_SYMBOL = "unknown_symbol"  # valid, but not a symbol this deployment handles
    FUTURE = "future"  # stamped further ahead of our clock than skew explains
    OUTLIER = "outlier"  # its price is too far from the last one (off by default)
    LATE = "late"  # arrived after its bucket closed (set by the aggregator)


@dataclass(frozen=True, slots=True)
class Rejected:
    source: str
    reason: RejectReason
    payload: str
    detail: str = ""


type SourceEvent = Trade | Rejected

# What decoding a hostile or garbled frame can raise. RecursionError: deeply nested JSON.
BAD_PAYLOAD = (
    ArithmeticError,
    ValueError,
    KeyError,
    TypeError,
    AttributeError,
    IndexError,
    RecursionError,
)


def parse_trade(source: str, payload: str, **fields: Any) -> Trade | Rejected:
    """Build a trade from decoded fields, or a ``Rejected`` naming what was wrong."""
    try:
        return Trade(source=source, **fields)
    except ValidationError as exc:
        return Rejected(source, RejectReason.MALFORMED, payload, _summarise(exc))


def _summarise(exc: ValidationError) -> str:
    return "; ".join(
        f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}" for err in exc.errors()
    )


class PriceGuard:
    """Refuses a price that jumps too far, until enough trades in a row confirm it.

    One bad print would mark a candle's high or low for good; a real move is
    confirmed by the trades that follow it.
    """

    CONFIRMATIONS = 10

    def __init__(self, max_jump_pct: float) -> None:
        self._max_jump = Decimal(str(max_jump_pct)) / 100
        self._last: dict[str, Decimal] = {}
        self._suspects: dict[str, tuple[Decimal, int]] = {}

    def _near(self, price: Decimal, reference: Decimal) -> bool:
        return abs(price - reference) <= reference * self._max_jump

    def accepts(self, trade: Trade) -> bool:
        symbol, price = trade.symbol, trade.price
        last = self._last.get(symbol)
        if last is not None and not self._near(price, last):
            suspect, seen = self._suspects.get(symbol, (price, 0))
            seen = seen + 1 if self._near(price, suspect) else 1
            if seen < self.CONFIRMATIONS:
                self._suspects[symbol] = (price, seen)
                return False
        self._suspects.pop(symbol, None)
        self._last[symbol] = price
        return True


class Normalizer:
    def __init__(
        self,
        symbols: Collection[str],
        *,
        dedup_window: int = 100_000,
        max_clock_skew: timedelta = timedelta(seconds=30),
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        aliases: Mapping[str, str] | None = None,
        max_price_jump_pct: float = 0,
    ) -> None:
        """``aliases`` maps our symbols to the source's, whose trades are renamed here."""
        self._ours = {theirs: ours for ours, theirs in (aliases or {}).items()}
        self._guard = PriceGuard(max_price_jump_pct) if max_price_jump_pct else None
        self._symbols = frozenset(symbols)
        self._window = dedup_window
        self._max_skew = max_clock_skew
        self._clock = clock
        # A dict keeps insertion order, so the oldest key is always first:
        # a FIFO window with O(1) insert, lookup and eviction.
        self._seen: dict[tuple[str, str, str], None] = {}

    def admit(self, given: Trade) -> Trade | Rejected | None:
        """Return the trade if accepted, a rejection, or ``None`` for a duplicate."""
        trade = given
        if given.symbol in self._ours:
            trade = given.model_copy(update={"symbol": self._ours[given.symbol]})
        # A rejection keeps the trade as given, so that a replay can rename it again.
        if trade.symbol not in self._symbols:
            return self._reject(given, RejectReason.UNKNOWN_SYMBOL, trade.symbol)
        if trade.ts_exchange - self._clock() > self._max_skew:
            return self._reject(given, RejectReason.FUTURE, trade.ts_exchange.isoformat())

        key = trade.key
        if key in self._seen:
            return None
        if self._guard and not self._guard.accepts(trade):
            return self._reject(given, RejectReason.OUTLIER, str(trade.price))
        self._seen[key] = None
        if len(self._seen) > self._window:
            del self._seen[next(iter(self._seen))]
        return trade

    @staticmethod
    def _reject(trade: Trade, reason: RejectReason, detail: str) -> Rejected:
        return Rejected(trade.source, reason, trade.model_dump_json(), detail)
