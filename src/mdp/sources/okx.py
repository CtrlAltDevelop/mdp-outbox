"""OKX spot: the v5 public ``trades-all`` channel.

Wire format::

    {"arg": {"channel": "trades-all", "instId": "BTC-USDT"},
     "data": [{"instId": "BTC-USDT", "tradeId": "1113891419", "px": "48657.8",
               "sz": "0.0001", "side": "buy", "ts": "1798624380436", "source": "0"}]}

``side`` is the taker's. The plain ``trades`` channel merges the fills of one
order, which would make the trade count wrong. Instruments are named like our
symbols, and trade ids are numbered per instrument. The server closes a
connection that is silent for 30 seconds, and answers the text ``ping``.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Callable, Collection, Sequence
from datetime import UTC, datetime

from mdp.normalizer import BAD_PAYLOAD, Rejected, RejectReason, SourceEvent, parse_trade
from mdp.schema import Side
from mdp.sources.ws import WebSocketFeed
from mdp.timeframes import from_ms

WS_URL = "wss://ws.okx.com/ws/v5/business"
SOURCE = "okx"
_PING = "ping"


def subscribe_message(symbols: Sequence[str]) -> str:
    args = [{"channel": "trades-all", "instId": s} for s in symbols]
    return json.dumps({"op": "subscribe", "args": args})


def parse_message(
    raw: str, symbols: Collection[str], now: datetime | None = None
) -> list[SourceEvent]:
    if raw == "pong":
        return []
    try:
        message = json.loads(raw)
        if message.get("event") == "error":  # a refused subscription
            return [Rejected(SOURCE, RejectReason.MALFORMED, raw, str(message.get("msg")))]
        if message.get("event") or message["arg"]["channel"] != "trades-all":
            return []  # acks and notices
        ingested = now or datetime.now(UTC)
        events: list[SourceEvent] = []
        for item in message["data"]:
            symbol = item["instId"]
            if symbol not in symbols:
                events.append(Rejected(SOURCE, RejectReason.UNKNOWN_SYMBOL, raw, str(symbol)))
                continue
            events.append(
                parse_trade(
                    SOURCE,
                    raw,
                    symbol=symbol,
                    trade_id=str(item["tradeId"]),
                    price=item["px"],
                    qty=item["sz"],
                    side=Side(item["side"]),
                    ts_exchange=from_ms(int(item["ts"])),
                    ts_ingested=ingested,
                )
            )
        return events
    except BAD_PAYLOAD as exc:
        return [Rejected(SOURCE, RejectReason.MALFORMED, raw, repr(exc))]


class OkxSource:
    def __init__(
        self,
        symbols: Sequence[str],
        *,
        url: str = WS_URL,
        feed_factory: Callable[..., WebSocketFeed] = WebSocketFeed,
    ) -> None:
        self._symbols = frozenset(symbols)
        self._feed = feed_factory(url, subscribe=[subscribe_message(symbols)], heartbeat=_PING)

    @property
    def name(self) -> str:
        return SOURCE

    async def events(self) -> AsyncIterator[SourceEvent]:
        async for raw in self._feed.messages():
            for event in parse_message(raw, self._symbols):
                yield event
