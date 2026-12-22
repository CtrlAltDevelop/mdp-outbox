"""Bybit spot: the v5 public ``publicTrade`` topic.

Wire format::

    {"topic": "publicTrade.BTCUSDT", "type": "snapshot", "ts": 1672304486868,
     "data": [{"T": 1672304486865, "s": "BTCUSDT", "S": "Buy", "v": "0.001",
               "p": "16578.50", "i": "2290000000061240350", "BT": false}]}

``S`` is the taker's side. Trade ids are numbered per symbol, so the symbol is
part of ours. Spot accepts ten topics per subscribe request, and the server
expects an application-level ping every 20 seconds.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from datetime import UTC, datetime

from mdp.normalizer import Rejected, RejectReason, SourceEvent, parse_trade
from mdp.schema import Side
from mdp.sources.ws import WebSocketFeed
from mdp.timeframes import from_ms

WS_URL = "wss://stream.bybit.com/v5/public/spot"
SOURCE = "bybit"
_TOPICS_PER_REQUEST = 10
_PING = json.dumps({"op": "ping"})
_TAKER_SIDE = {"Buy": Side.BUY, "Sell": Side.SELL}


def venue_symbol(symbol: str) -> str:
    return symbol.replace("-", "")


def subscribe_messages(symbols: Sequence[str]) -> list[str]:
    topics = [f"publicTrade.{venue_symbol(s)}" for s in symbols]
    return [
        json.dumps({"op": "subscribe", "args": topics[i : i + _TOPICS_PER_REQUEST]})
        for i in range(0, len(topics), _TOPICS_PER_REQUEST)
    ]


def parse_message(
    raw: str, symbols: Mapping[str, str], now: datetime | None = None
) -> list[SourceEvent]:
    """Decode one frame. ``symbols`` maps venue names (``BTCUSDT``) to canonical ones."""
    try:
        message = json.loads(raw)
        if message.get("success") is False:  # a refused subscription
            return [Rejected(SOURCE, RejectReason.MALFORMED, raw, str(message.get("ret_msg")))]
        if not str(message.get("topic", "")).startswith("publicTrade."):
            return []  # acks, pongs
        ingested = now or datetime.now(UTC)
        events: list[SourceEvent] = []
        for item in message["data"]:
            symbol = symbols.get(item["s"])
            if symbol is None:
                events.append(Rejected(SOURCE, RejectReason.UNKNOWN_SYMBOL, raw, str(item["s"])))
                continue
            events.append(
                parse_trade(
                    SOURCE,
                    raw,
                    symbol=symbol,
                    trade_id=f"{item['s']}:{item['i']}",
                    price=item["p"],
                    qty=item["v"],
                    side=_TAKER_SIDE[item["S"]],
                    ts_exchange=from_ms(item["T"]),
                    ts_ingested=ingested,
                )
            )
        return events
    except (ArithmeticError, ValueError, KeyError, TypeError, AttributeError) as exc:
        return [Rejected(SOURCE, RejectReason.MALFORMED, raw, repr(exc))]


class BybitSource:
    def __init__(
        self,
        symbols: Sequence[str],
        *,
        url: str = WS_URL,
        feed_factory: Callable[..., WebSocketFeed] = WebSocketFeed,
    ) -> None:
        self._symbols = {venue_symbol(s): s for s in symbols}
        self._feed = feed_factory(url, subscribe=subscribe_messages(symbols), heartbeat=_PING)

    @property
    def name(self) -> str:
        return SOURCE

    async def events(self) -> AsyncIterator[SourceEvent]:
        async for raw in self._feed.messages():
            for event in parse_message(raw, self._symbols):
                yield event
