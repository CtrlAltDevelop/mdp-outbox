"""The Coinbase Exchange adapter and history client.

``coinbase_trades.jsonl`` holds unedited frames from the public feed and
``coinbase_candles.json`` an unedited public candles response.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from mdp import dlq
from mdp.backfill import CoinbaseKlines, parse_coinbase_candles
from mdp.cli import build_source, kline_source
from mdp.config import Settings
from mdp.normalizer import Rejected, RejectReason
from mdp.schema import Side, Trade
from mdp.sources import coinbase
from mdp.sources.engine import EngineFormat
from mdp.timeframes import to_ms
from tests.helpers import at

FIXTURES = Path(__file__).parent / "fixtures"
NOW = datetime(2026, 12, 14, 15, 0, tzinfo=UTC)
SYMBOLS = {"BTC-USD": "BTC-USD", "ETH-USD": "ETH-USD"}
FRAMES = (FIXTURES / "coinbase_trades.jsonl").read_text(encoding="utf-8").splitlines()


def test_recorded_frames_decode_and_control_frames_are_skipped() -> None:
    events = [e for raw in FRAMES for e in coinbase.parse_message(raw, SYMBOLS, NOW)]

    trades = [e for e in events if isinstance(e, Trade)]
    assert len(trades) == len(events) == sum('match"' in raw for raw in FRAMES)
    assert len({t.key for t in trades}) == len(trades)


def test_fields_map_and_the_side_is_the_takers() -> None:
    [first] = coinbase.parse_message(FRAMES[1], SYMBOLS, NOW)

    assert first == Trade(
        source="coinbase",
        symbol="BTC-USD",
        trade_id="BTC-USD:1185619455",  # ids are numbered per product
        price=Decimal("46648.67"),
        qty=Decimal("0.0000105"),
        side=Side.BUY,  # the feed says "sell": that is the resting order
        ts_exchange=datetime(2026, 12, 14, 14, 54, 30, 910_980, tzinfo=UTC),
        ts_ingested=NOW,
    )


@pytest.mark.parametrize(
    ("raw", "reason"),
    [
        ("not json", RejectReason.MALFORMED),
        ('{"type":"error","message":"Failed to subscribe"}', RejectReason.MALFORMED),
        ('{"type":"match","product_id":"BTC-USD"}', RejectReason.MALFORMED),
        ('{"type":"match","product_id":"XRP-USD"}', RejectReason.UNKNOWN_SYMBOL),
    ],
)
def test_bad_frames_become_rejections(raw: str, reason: RejectReason) -> None:
    [event] = coinbase.parse_message(raw, SYMBOLS)

    assert isinstance(event, Rejected)
    assert (event.reason, event.payload) == (reason, raw)


def test_the_subscription_names_every_product() -> None:
    assert json.loads(coinbase.subscribe_message(["BTC-USD", "ETH-USD"])) == {
        "type": "subscribe",
        "product_ids": ["BTC-USD", "ETH-USD"],
        "channels": ["matches", "heartbeat"],
    }


def test_a_recorded_candles_response() -> None:
    rows = json.loads((FIXTURES / "coinbase_candles.json").read_text(encoding="utf-8"))
    start = rows[-1][0] * 1000

    candles = parse_coinbase_candles("BTC-USD", rows, start, rows[0][0] * 1000)

    assert [c.time for c in candles] == [start + i * 60_000 for i in range(5)]  # oldest first
    first = candles[0]  # [time, low, high, open, close, volume]
    assert (first.low, first.high, first.open, first.close, first.volume) == (
        Decimal("47535.95"),
        Decimal("47627.1"),
        Decimal("47568.4"),
        Decimal("47559.72"),
        Decimal("14.65065817"),
    )
    typical = (first.high + first.low + first.close) / 3
    assert first.quote_volume == (typical * first.volume).quantize(Decimal("1e-8"))
    assert (first.trades, first.buy_volume, first.closed) == (0, None, True)


async def test_the_history_client_pages_300_minutes_at_a_time() -> None:
    seen: list[httpx.URL] = []
    pauses: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url)
        start, end = (
            to_ms(datetime.fromisoformat(request.url.params[k])) for k in ("start", "end")
        )
        rows = [[t // 1000, 1, 1, 1, 1, 1] for t in range(end, start - 1, -60_000)]
        return httpx.Response(200, json=rows)

    async def pause(seconds: float) -> None:
        pauses.append(seconds)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        candles = await CoinbaseKlines(http, sleep=pause).klines(
            "BTC-USD", to_ms(at(0)), to_ms(at(700))
        )

    assert [c.time for c in candles] == [to_ms(at(m)) for m in range(700)]
    assert len(seen) == 3
    assert len(pauses) == 2  # the public limit is 10 requests a second
    assert seen[0].path == "/products/BTC-USD/candles"
    assert seen[0].params["granularity"] == "60"


async def test_the_history_client_paces_separate_ranges_too() -> None:
    """Repair asks once per gap: unpaced, many small gaps hit 429 and nothing is written."""
    pauses: list[float] = []

    async def pause(seconds: float) -> None:
        pauses.append(seconds)

    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=[]))
    async with httpx.AsyncClient(transport=transport) as http:
        history = CoinbaseKlines(http, sleep=pause)
        for minute in (0, 2, 4):
            await history.klines("BTC-USD", to_ms(at(minute)), to_ms(at(minute + 1)))

    assert len(pauses) == 2


async def test_the_history_client_raises_on_an_error_status() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"message": "NotFound"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        with pytest.raises(httpx.HTTPStatusError):
            await CoinbaseKlines(http).klines("NOPE-USD", 0, 60_000)


async def test_coinbase_is_selectable_and_its_dead_letters_replayable() -> None:
    settings = Settings.model_validate(
        {"symbols": "BTC-USD", "source": "coinbase", "repair_source": "coinbase"}
    )

    assert build_source(settings).name == "coinbase"
    async with httpx.AsyncClient() as http:
        assert kline_source(settings, http).name == "coinbase"
    [event] = dlq.decode("coinbase", FRAMES[1], ["BTC-USD"], EngineFormat())
    assert isinstance(event, Trade)
