"""``mdp status``: watermark, stream lag, gaps and dead letters per symbol."""

from __future__ import annotations

import redis.asyncio as aioredis

from mdp import status
from mdp.cli import parse_args
from mdp.normalizer import Rejected, RejectReason
from mdp.storage import Store
from mdp.streams import DLQ_STREAM, dead_letter, trades_stream
from mdp.timeframes import to_ms
from tests.helpers import at, trade
from tests.test_store import candle

SYMBOLS = ["BTC-USDT", "ETH-USDT"]
HOUR = 60 * 60_000


async def add(redis: aioredis.Redis, reason: RejectReason, payload: str, detail: str = "") -> None:
    fields = dead_letter(Rejected("binance", reason, payload, detail), "ingest")
    await redis.xadd(DLQ_STREAM, fields)  # type: ignore[arg-type]


async def test_status_reports_each_symbol(redis: aioredis.Redis, store: Store) -> None:
    async with store.transaction() as tx:
        await tx.upsert_candles([candle(m) for m in (0, 1, 4, 6)])
        await tx.save_states({"BTC-USDT": {"watermark": to_ms(at(8)), "open": []}})
    stream = trades_stream("BTC-USDT")
    await redis.xgroup_create(stream, "aggregator", id="0", mkstream=True)
    for i in range(3):
        await redis.xadd(stream, {"data": str(i)})
    await redis.xreadgroup("aggregator", "a", {stream: ">"}, count=1)
    await add(redis, RejectReason.LATE, trade(at(0)).model_dump_json())
    await add(redis, RejectReason.MALFORMED, '{"data":{"e":"trade","s":"BTCUSDT"}}')
    await add(redis, RejectReason.UNKNOWN_SYMBOL, "{}", "XRPUSDT")
    await add(redis, RejectReason.MALFORMED, "not json")

    report = await status.collect(redis, store, SYMBOLS, lookback_ms=HOUR)

    btc, eth = report.symbols
    assert (btc.watermark, btc.pending) == (to_ms(at(8)), 1)
    assert btc.lag in (2, None)  # Redis 7 counts it; older servers cannot
    assert (btc.missing_minutes, btc.gaps) == (4, 3)  # 10:02-03, 10:05, 10:07
    assert btc.dead_letters == {"late": 1, "malformed": 1}
    assert (eth.watermark, eth.lag, eth.pending, eth.missing_minutes) == (None, None, None, 0)
    assert report.other_dead_letters == {
        "XRPUSDT": {"unknown_symbol": 1},
        "unknown": {"malformed": 1},
    }

    text = status.render(report, now_ms=to_ms(at(9)))
    assert "BTC-USDT" in text
    assert "2026-09-24T10:08:00+00:00 (60s ago)" in text
    assert "4 min in 3 gaps" in text
    assert "late=1 malformed=1" in text
    assert "XRPUSDT" in text


def test_status_subcommand_parses() -> None:
    assert parse_args(["status"]).command == "status"
