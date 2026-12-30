"""Bitstamp spot: the public ``live_trades`` channels.

Wire format::

    {"data": {"id": 719240634, "amount_str": "0.00010390", "price_str": "48614.68",
              "type": 1, "microtimestamp": "1798624392732000", ...},
     "channel": "live_trades_btcusd", "event": "trade"}

``type`` is the taker's side: 0 bought, 1 sold. ``amount`` and ``price`` come as
JSON numbers too; the strings keep every digit. Bitstamp confirms a subscription
to a pair that does not exist, and then sends nothing for it.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta

from mdp.normalizer import BAD_PAYLOAD, Rejected, RejectReason, SourceEvent, parse_trade
from mdp.schema import Side
from mdp.sources.ws import WebSocketFeed

WS_URL = "wss://ws.bitstamp.net"
SOURCE = "bitstamp"
_CHANNEL = "live_trades_"
_HEARTBEAT = json.dumps({"event": "bts:heartbeat"})
_TAKER_SIDE = {0: Side.BUY, 1: Side.SELL}
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def venue_symbol(symbol: str) -> str:
    return symbol.replace("-", "").lower()


def subscribe_messages(symbols: Sequence[str]) -> list[str]:
    return [
        json.dumps({"event": "bts:subscribe", "data": {"channel": _CHANNEL + venue_symbol(s)}})
        for s in symbols
    ]


def parse_message(
    raw: str, symbols: Mapping[str, str], now: datetime | None = None
) -> list[SourceEvent]:
    """Decode one frame. ``symbols`` maps venue names (``btcusd``) to canonical ones."""
    try:
        message = json.loads(raw)
        if message["event"] == "bts:error":
            return [Rejected(SOURCE, RejectReason.MALFORMED, raw, str(message.get("data")))]
        if message["event"] != "trade":
            return []  # confirmations and heartbeats
        pair = message["channel"].removeprefix(_CHANNEL)
        symbol = symbols.get(pair)
        if symbol is None:
            return [Rejected(SOURCE, RejectReason.UNKNOWN_SYMBOL, raw, pair)]
        data = message["data"]
        return [
            parse_trade(
                SOURCE,
                raw,
                symbol=symbol,
                trade_id=str(data["id"]),
                price=data["price_str"],
                qty=data["amount_str"],
                side=_TAKER_SIDE[data["type"]],
                ts_exchange=_EPOCH + timedelta(microseconds=int(data["microtimestamp"])),
                ts_ingested=now or datetime.now(UTC),
            )
        ]
    except BAD_PAYLOAD as exc:
        return [Rejected(SOURCE, RejectReason.MALFORMED, raw, repr(exc))]


class BitstampSource:
    def __init__(
        self,
        symbols: Sequence[str],
        *,
        url: str = WS_URL,
        feed_factory: Callable[..., WebSocketFeed] = WebSocketFeed,
    ) -> None:
        self._symbols = {venue_symbol(s): s for s in symbols}
        self._feed = feed_factory(url, subscribe=subscribe_messages(symbols), heartbeat=_HEARTBEAT)

    @property
    def name(self) -> str:
        return SOURCE

    async def events(self) -> AsyncIterator[SourceEvent]:
        async for raw in self._feed.messages():
            for event in parse_message(raw, self._symbols):
                yield event
