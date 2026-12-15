"""Coinbase Exchange: the public ``matches`` channel.

Canonical symbols are Coinbase's product ids (``BTC-USD``). No authentication.

Wire format::

    {"type": "match", "trade_id": 1185619456, "side": "sell", "size": "0.00003687",
     "price": "46648.67", "product_id": "BTC-USD", "time": "2026-12-14T14:54:31.342693Z",
     "sequence": 141880020523, "maker_order_id": "...", "taker_order_id": "..."}

``side`` is the **maker's** side, so the taker's is the opposite. ``trade_id``
is numbered per product, so the product is part of our id. The first frame per
product after subscribing is a ``last_match``, a trade like any other; the
``heartbeat`` channel keeps a quiet connection from looking dead.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from datetime import UTC, datetime

from mdp.normalizer import Rejected, RejectReason, SourceEvent, parse_trade
from mdp.schema import Side
from mdp.sources.ws import WebSocketFeed

WS_URL = "wss://ws-feed.exchange.coinbase.com"
SOURCE = "coinbase"
_TAKER_SIDE = {"buy": Side.SELL, "sell": Side.BUY}


def subscribe_message(symbols: Sequence[str]) -> str:
    return json.dumps(
        {"type": "subscribe", "product_ids": list(symbols), "channels": ["matches", "heartbeat"]}
    )


def parse_message(
    raw: str, symbols: Mapping[str, str], now: datetime | None = None
) -> list[SourceEvent]:
    """Decode one frame. ``symbols`` maps product ids to canonical ones."""
    try:
        data = json.loads(raw)
        kind = data.get("type")
        if kind == "error":
            return [Rejected(SOURCE, RejectReason.MALFORMED, raw, str(data.get("message")))]
        if kind not in ("match", "last_match"):
            return []  # subscriptions, heartbeat
        product = data["product_id"]
        symbol = symbols.get(product)
        if symbol is None:
            return [Rejected(SOURCE, RejectReason.UNKNOWN_SYMBOL, raw, product)]
        return [
            parse_trade(
                SOURCE,
                raw,
                symbol=symbol,
                trade_id=f"{product}:{data['trade_id']}",
                price=data["price"],
                qty=data["size"],
                side=_TAKER_SIDE[data["side"]],
                ts_exchange=data["time"],
                ts_ingested=now or datetime.now(UTC),
            )
        ]
    except (ArithmeticError, ValueError, KeyError, TypeError, AttributeError) as exc:
        return [Rejected(SOURCE, RejectReason.MALFORMED, raw, repr(exc))]


class CoinbaseSource:
    def __init__(
        self,
        symbols: Sequence[str],
        *,
        url: str = WS_URL,
        feed_factory: Callable[..., WebSocketFeed] = WebSocketFeed,
    ) -> None:
        self._symbols = {s: s for s in symbols}
        # Heartbeats arrive every second, so 15s of silence is a dead feed.
        self._feed = feed_factory(url, subscribe=[subscribe_message(symbols)], stale_after_s=15.0)

    @property
    def name(self) -> str:
        return SOURCE

    async def events(self) -> AsyncIterator[SourceEvent]:
        async for raw in self._feed.messages():
            for event in parse_message(raw, self._symbols):
                yield event
