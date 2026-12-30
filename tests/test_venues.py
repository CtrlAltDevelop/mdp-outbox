"""OKX and Bitstamp from recorded responses, and the settings that shape any source."""

from __future__ import annotations

import json
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
import redis.asyncio as aioredis
from pydantic import ValidationError

from mdp import dlq
from mdp.cli import build_source, engine_format, kline_source, normalizer
from mdp.config import Settings
from mdp.klines import (
    AliasedKlines,
    BitstampKlines,
    OkxKlines,
    RetryTransport,
    parse_bitstamp_ohlc,
    parse_okx_candles,
)
from mdp.normalizer import Normalizer, Rejected, RejectReason
from mdp.schema import Side, Trade
from mdp.sources import bitstamp, engine, okx
from mdp.sources.binance import BinanceSource
from mdp.streams import DLQ_STREAM, dead_letter, trades_stream
from mdp.timeframes import to_ms
from tests.helpers import at, trade

FIXTURES = Path(__file__).parent / "fixtures"
M1 = 60_000


def settings(**values: Any) -> Settings:
    return Settings(_env_file=None, **values)  # type: ignore[call-arg]


def frames(name: str) -> list[str]:
    return (FIXTURES / name).read_text().splitlines()


def test_okx_trades_from_a_recorded_session() -> None:
    events = [e for raw in frames("okx_trades.jsonl") for e in okx.parse_message(raw, {"BTC-USDT"})]
    trades = [e for e in events if isinstance(e, Trade)]
    refused = [e for e in events if isinstance(e, Rejected)]

    first = trades[0]
    assert (first.source, first.symbol, first.trade_id) == ("okx", "BTC-USDT", "1113891419")
    assert (first.price, first.qty) == (Decimal("48657.8"), Decimal("0.0001"))
    assert to_ms(first.ts_exchange) == 1798624380436
    assert [t.side for t in trades] == [Side.BUY] * 4 + [Side.SELL]
    [no_such_market] = refused  # notices, acks and `pong` are not events
    assert "NOPE-USDT doesn't exist" in no_such_market.detail


def test_bitstamp_trades_from_a_recorded_session() -> None:
    lookup = {bitstamp.venue_symbol("BTC-USD"): "BTC-USD"}
    events = [
        e for raw in frames("bitstamp_trades.jsonl") for e in bitstamp.parse_message(raw, lookup)
    ]
    assert len(events) == 5
    first = events[0]
    assert isinstance(first, Trade)
    assert (first.symbol, first.trade_id, first.side) == ("BTC-USD", "719240634", Side.SELL)
    assert (str(first.price), str(first.qty)) == ("48614.68", "0.00010390")
    assert first.ts_exchange.microsecond == 732_000


@pytest.mark.parametrize("raw", ["", "[]", "{}", '{"data":5}', "[" * 100_000, "null"])
def test_garbled_frames_are_rejected_not_raised(raw: str) -> None:
    for events in (okx.parse_message(raw, {"BTC-USDT"}), bitstamp.parse_message(raw, {})):
        assert [type(e) for e in events] == [Rejected]


def test_other_symbols_are_reported() -> None:
    raw = frames("okx_trades.jsonl")[1]
    [event] = okx.parse_message(raw, {"ETH-USDT"})
    assert isinstance(event, Rejected)
    assert (event.reason, event.detail) == (RejectReason.UNKNOWN_SYMBOL, "BTC-USDT")
    [event] = bitstamp.parse_message(frames("bitstamp_trades.jsonl")[-1], {})
    assert isinstance(event, Rejected)
    assert event.detail == "btcusd"


def test_candles_from_recorded_responses() -> None:
    rows = json.loads((FIXTURES / "okx_candles.json").read_text())["data"]
    start = 1798623540000
    candles = parse_okx_candles("BTC-USDT", rows, start, start + 2 * M1)
    assert [c.time for c in candles] == [start, start + M1]  # oldest first, inside the range
    assert (candles[0].open, candles[0].volume) == (Decimal("48657.9"), Decimal("1.40132713"))
    assert candles[0].quote_volume == Decimal("68232.888351382")
    unfinished = [[*rows[0][:8], "0"]]
    assert parse_okx_candles("BTC-USDT", unfinished, 0, 2**60) == []

    body = json.loads((FIXTURES / "bitstamp_ohlc.json").read_text())
    start = 1798563780000
    candles = parse_bitstamp_ohlc("BTC-USD", body, start, start + 3 * M1)
    assert [c.time for c in candles] == [start, start + M1, start + 2 * M1]
    assert (candles[0].high, candles[0].low) == (Decimal("48136.23"), Decimal("48105.74"))
    assert candles[0].buy_volume is None


def client(handler: Callable[[httpx.Request], httpx.Response]) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_both_clients_page_through_a_long_range() -> None:
    async def no_wait(_: float) -> None: ...

    def okx_api(request: httpx.Request) -> httpx.Response:
        query = request.url.params
        times = range(int(query["before"]) + 1, int(query["after"]), M1)
        rows = [[str(t), "1", "1", "1", "1", "2", "2", "2", "1"] for t in reversed(times)]
        assert len(rows) <= 300
        return httpx.Response(200, json={"code": "0", "data": rows, "msg": ""})

    def bitstamp_api(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/v2/ohlc/btcusdt/"
        query = request.url.params
        times = range(int(query["start"]), int(query["end"]) + 1, 60)
        assert len(times) <= 1_000
        bar = dict.fromkeys(("open", "high", "low", "close", "volume"), "1")
        rows = [{"timestamp": str(t), **bar} for t in times]
        return httpx.Response(200, json={"data": {"ohlc": rows}})

    wanted = list(range(0, 2_100 * M1, M1))
    async with client(okx_api) as a, client(bitstamp_api) as b:
        for source in (OkxKlines(a, sleep=no_wait), BitstampKlines(b)):
            candles = await source.klines("BTC-USDT", 0, 2_100 * M1)
            assert [c.time for c in candles] == wanted


async def test_okx_errors_come_with_http_200() -> None:
    async with client(lambda _: httpx.Response(200, json={"code": "51001", "msg": "no"})) as http:
        with pytest.raises(RuntimeError, match="51001"):
            await OkxKlines(http).klines("BTC-USDT", 0, M1)


@pytest.mark.parametrize("name", ["binance", "kraken", "coinbase", "bybit", "okx", "bitstamp"])
async def test_every_venue_can_be_reached_at_another_address(name: Any) -> None:
    source: Any = build_source(settings(source=name, source_url="wss://eu.example/ws"))
    assert source.name == name
    assert source._feed.url.startswith("wss://eu.example/ws")

    asked: list[httpx.URL] = []

    def handler(request: httpx.Request) -> httpx.Response:
        asked.append(request.url)
        return httpx.Response(503)

    async with client(handler) as http:
        venue = kline_source(
            settings(repair_source=name, repair_url="https://eu.example/base/"), http
        )
        with pytest.raises(httpx.HTTPStatusError):
            await venue.klines("BTC-USDT", 0, M1)
    assert str(asked[0]).startswith("https://eu.example/base/")
    assert "//" not in asked[0].path


@pytest.mark.parametrize(
    "bad",
    [
        {"source_url": "https://x"},
        {"repair_url": "file:///etc/passwd"},
        {"symbol_aliases": "BTC-USDT"},
        {"symbol_aliases": "BTC-USDT=btcusd"},
        {"symbols": "BTC-USDT,BTC-USD", "symbol_aliases": "BTC-USDT=BTC-USD"},
        {"engine_fields": "cost=px"},
        {"max_price_jump_pct": -1},
    ],
)
def test_source_settings_are_checked_at_startup(bad: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        settings(**bad)


ALIASED = {"symbols": "BTC-USDT", "symbol_aliases": "BTC-USDT=BTC-USD"}


async def test_an_alias_serves_a_venues_market_under_our_symbol() -> None:
    config = settings(source="binance", **ALIASED)
    source = build_source(config)
    assert isinstance(source, BinanceSource)
    assert "btcusd@trade" in source._feed.url

    admitted = normalizer(config).admit(trade(at(0), symbol="BTC-USD"))
    assert isinstance(admitted, Trade)
    assert admitted.symbol == "BTC-USDT"

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params["symbol"] == "BTCUSD"
        return httpx.Response(200, json=json.loads((FIXTURES / "binance_klines.json").read_text()))

    async with client(handler) as http:
        venue = kline_source(settings(repair_source="binance", **ALIASED), http)
        assert isinstance(venue, AliasedKlines)
        assert venue.PAGE == 1_000
        candles = await venue.klines("BTC-USDT", 0, 2**45)
    assert {c.symbol for c in candles} == {"BTC-USDT"}


async def test_a_dead_letter_is_replayed_under_our_symbol(redis: aioredis.Redis) -> None:
    aliases = {"BTC-USDT": "ETH-USDT", "ETH-USDT": "BTC-USDT"}  # swapped: renamed once, not twice
    early = Normalizer(["SOL-USDT"], aliases=aliases)
    refused = early.admit(trade(at(0), symbol="ETH-USDT"))
    assert isinstance(refused, Rejected)
    await redis.xadd(DLQ_STREAM, dead_letter(refused, "ingest"))  # type: ignore[arg-type]

    fmt = engine.DEFAULT_FORMAT
    report = await dlq.replay(redis, ["BTC-USDT", "ETH-USDT"], fmt, aliases=aliases)

    assert report.replayed == 1
    assert await redis.xlen(trades_stream("BTC-USDT")) == 1


def test_the_engines_field_names_and_clock_are_settings() -> None:
    config = settings(
        engine_fields="price=px, qty=sz,trade_id=id,side=aggressor", engine_ts_unit="us"
    )
    raw = json.dumps(
        {"id": 7, "symbol": "BTCUSDT", "px": "5", "sz": "2", "aggressor": "sell", "ts": 1_500_000}
    )
    [event] = engine.parse_message(raw, engine_format(config), engine.symbol_lookup(["BTC-USDT"]))
    assert isinstance(event, Trade)
    assert (event.trade_id, event.price, event.qty, event.side) == (
        "7",
        Decimal(5),
        Decimal(2),
        Side.SELL,
    )
    assert to_ms(event.ts_exchange) == 1_500


def test_a_single_bad_print_is_refused_and_a_real_move_accepted() -> None:
    gate = Normalizer(["BTC-USDT"], max_price_jump_pct=5)

    def admit(price: str, i: int) -> str:
        got = gate.admit(trade(at(0), price, trade_id=i))
        return got.reason.value if isinstance(got, Rejected) else "ok"

    assert [admit("100", 0), admit("104.9", 1), admit("50", 2), admit("105", 3)] == [
        "ok",
        "ok",
        "outlier",
        "ok",
    ]
    # Scattered bad prints never add up; ten that agree are the new price.
    assert {admit(str(200 + 100 * i), 10 + i) for i in range(20)} == {"outlier"}
    moves = [admit("150", 100 + i) for i in range(11)]
    assert moves == ["outlier"] * 9 + ["ok"] * 2
    # What was refused on the way can be replayed: that takes no notice of the guard.
    assert isinstance(Normalizer(["BTC-USDT"]).admit(trade(at(0), "150", trade_id=100)), Trade)


class Script:
    """Answers with each item in turn, and records the waits between them."""

    def __init__(self, *answers: httpx.Response | Exception) -> None:
        self.answers = list(answers)
        self.waits: list[float] = []

    def __call__(self, _: httpx.Request) -> httpx.Response:
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def sleep(self, seconds: float) -> None:
        self.waits.append(seconds)

    async def get(self, **options: Any) -> httpx.Response:
        transport = RetryTransport(httpx.MockTransport(self), sleep=self.sleep, **options)
        async with httpx.AsyncClient(transport=transport) as http:
            return await http.get("https://venue.example/")


async def test_rate_limits_and_lost_connections_are_waited_out() -> None:
    venue = Script(
        httpx.Response(429, headers={"Retry-After": "7"}),
        httpx.ConnectError("reset"),
        httpx.Response(502),
        httpx.Response(200, text="ok"),
    )
    assert (await venue.get()).text == "ok"
    assert venue.waits == [7, 2, 4]


async def test_retries_end() -> None:
    assert (
        await Script(*(httpx.Response(500) for _ in range(3))).get(retries=2)
    ).status_code == 500
    refused = Script(httpx.Response(404))
    assert (await refused.get()).status_code == 404
    banned = Script(httpx.Response(429, headers={"Retry-After": "3600"}))
    assert (await banned.get()).status_code == 429
    assert refused.waits == banned.waits == []
