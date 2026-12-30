"""Redis key names and the encoding of what travels through them.

* ``mdp:trades:{symbol}`` — one stream per symbol. A symbol's trades must be
  folded by one aggregator in order, so the symbol is the unit of partitioning.
* ``mdp:dlq`` — one dead-letter stream for everything refused, with the
  reason, the stage that refused it and the original payload.
* ``mdp:candles`` — closed candles, at least once, if ``MDP_CANDLE_EVENTS`` is on.
* ``candles:{symbol}:{tf}`` — a pub/sub channel of candle snapshots. Pub/sub
  rather than a stream because every message is a whole snapshot: a client that
  misses one is corrected by the next, and history lives in the database.
* ``trades:{symbol}`` — a pub/sub channel of newly counted trades, a JSON array
  per batch. At most once: history is in the trade log.
"""

from __future__ import annotations

from datetime import UTC, datetime

from pydantic import ValidationError

from mdp.normalizer import Rejected, RejectReason
from mdp.schema import Trade
from mdp.timeframes import Timeframe

DLQ_STREAM = "mdp:dlq"
CANDLES_STREAM = "mdp:candles"
CANDLE_CHANNEL_PREFIX = "candles:"
TRADE_CHANNEL_PREFIX = "trades:"

type Fields = dict[str, str]


def trades_stream(symbol: str) -> str:
    return f"mdp:trades:{symbol}"


def candle_channel(symbol: str, tf: Timeframe | str) -> str:
    return f"{CANDLE_CHANNEL_PREFIX}{symbol}:{tf}"


def trade_channel(symbol: str) -> str:
    return f"{TRADE_CHANNEL_PREFIX}{symbol}"


def encode_trade(trade: Trade) -> Fields:
    return {"data": trade.model_dump_json()}


def decode_trade(fields: dict[bytes, bytes]) -> Trade | Rejected:
    raw = fields.get(b"data", b"")
    try:
        return Trade.model_validate_json(raw)
    except ValidationError as exc:
        payload = raw.decode("utf-8", errors="replace")
        return Rejected("unknown", RejectReason.MALFORMED, payload, str(exc.errors()[:3]))


def _encodable(value: object) -> str:
    # A lone surrogate from a JSON escape has no UTF-8 form: keep it as "\\ud800".
    return str(value).encode(errors="backslashreplace").decode()


def dead_letter(rejected: Rejected, stage: str) -> Fields:
    return {
        "reason": rejected.reason.value,
        "stage": stage,
        "source": rejected.source,
        "detail": _encodable(rejected.detail),
        "payload": _encodable(rejected.payload),
        "at": datetime.now(UTC).isoformat(),
    }
