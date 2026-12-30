"""The read endpoints beyond plain candle history."""

from __future__ import annotations

import base64
import json
from collections.abc import Iterator
from typing import Any

import pytest

from mdp.params import now_ms
from mdp.schema import Side
from mdp.storage.memory import MemoryStore
from mdp.timeframes import Timeframe, to_ms
from tests.helpers import at, trade
from tests.test_api import Harness, harness
from tests.test_store import candle

BTC: dict[str, Any] = {"symbol": "BTC-USDT"}
MINUTE = 60_000


@pytest.fixture
def api() -> Iterator[Harness]:
    yield from harness(MemoryStore())


def put(api: Harness, *candles: Any) -> None:
    api.store.candles.update({c.key: c for c in candles})


def get(api: Harness, path: str, status: int = 200, **params: Any) -> Any:
    renamed = {{"start": "from", "end": "to"}.get(k, k): v for k, v in params.items()}
    response = api.client.get(path, params=renamed)
    assert response.status_code == status, response.text
    return response.json()


def test_closed_leaves_out_the_open_candle(api: Harness) -> None:
    put(api, candle(0), candle(1, closed=False))
    span = {**BTC, "tf": "1m", "start": to_ms(at(0)), "end": to_ms(at(5))}
    assert len(get(api, "/v1/candles", **span)["candles"]) == 2
    assert [c["closed"] for c in get(api, "/v1/candles", closed=True, **span)["candles"]] == [True]


def test_descending_pages_reach_back_over_gaps(api: Harness) -> None:
    put(api, *(candle(m) for m in (0, 1, 500, 501, 502)))
    query = {**BTC, "tf": "1m", "end": to_ms(at(600)), "order": "desc", "limit": 2}
    seen, cursor = [], None
    while True:
        page = get(api, "/v1/candles", **query, **({} if cursor is None else {"cursor": cursor}))
        seen += [(c["time"] - to_ms(at(0))) // MINUTE for c in page["candles"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert seen == [502, 501, 500, 1, 0]


def test_fill_refuses_what_it_cannot_combine_with(api: Harness) -> None:
    get(api, "/v1/candles", 422, **BTC, tf="1m", fill="flat", order="desc")
    get(api, "/v1/candles", 422, **BTC, tf="1m", fill="flat", closed=True)


def test_ndjson_is_one_candle_a_line_with_the_cursor_in_a_header(api: Harness) -> None:
    put(api, candle(0), candle(2))
    query = {**BTC, "tf": "1m", "from": to_ms(at(0)), "to": to_ms(at(5)), "format": "ndjson"}
    page = api.client.get("/v1/candles", params={**query, "limit": 1})
    assert page.headers["content-type"].startswith("application/x-ndjson")
    assert [json.loads(line)["time"] for line in page.text.splitlines()] == [to_ms(at(0))]
    assert page.headers["X-Next-Cursor"] == str(to_ms(at(2)))

    filled = api.client.get("/v1/candles", params={**query, "fill": "flat"})
    assert [json.loads(x)["filled"] for x in filled.text.splitlines()] == [False, True, False]


def test_an_unchanged_answer_is_not_sent_again(api: Harness) -> None:
    put(api, candle(0))
    query = {**BTC, "tf": "1m", "from": to_ms(at(0)), "to": to_ms(at(5))}
    tag = api.client.get("/v1/candles", params=query).headers["etag"]

    same = api.client.get("/v1/candles", params=query, headers={"If-None-Match": f'"x", {tag}'})
    assert (same.status_code, same.content) == (304, b"")

    put(api, candle(0, c="99"))
    changed = api.client.get("/v1/candles", params=query, headers={"If-None-Match": tag})
    assert changed.status_code == 200
    assert changed.headers["etag"] != tag


def test_latest_candles_of_all_or_some_symbols(api: Harness) -> None:
    eth = candle(4).model_copy(update={"symbol": "ETH-USDT"})
    put(api, candle(0), candle(3), eth)
    every = get(api, "/v1/candles/latest", tf="1m")["candles"]
    assert {s: c["time"] for s, c in every.items()} == {
        "BTC-USDT": to_ms(at(3)),
        "ETH-USDT": to_ms(at(4)),
    }
    assert list(get(api, "/v1/candles/latest", tf="1m", symbols="ETH-USDT")["candles"]) == [
        "ETH-USDT"
    ]
    get(api, "/v1/candles/latest", 404, tf="1m", symbols="ETH-USDT,DOGE-USDT")


def test_resample_gives_whole_buckets_of_any_width(api: Harness) -> None:
    # 10:00 is a multiple of 7 minutes from the epoch plus 2, so buckets open at :05, :12, ...
    put(api, *(candle(m) for m in range(30)))
    offset = to_ms(at(0)) % (7 * MINUTE)
    body = get(api, "/v1/resample", **BTC, interval="7m", start=to_ms(at(0)), end=to_ms(at(20)))
    first = to_ms(at(0)) + (7 * MINUTE - offset) % (7 * MINUTE)
    assert body["interval"] == "7m"
    assert [c["time"] for c in body["candles"]] == list(range(first, to_ms(at(20)), 7 * MINUTE))
    assert {c["trades"] for c in body["candles"]} == {21}  # 7 whole minutes, even past `to`
    assert "tf" not in body["candles"][0]


def test_a_resampled_week_starts_on_monday_and_stays_open_until_it_ends(api: Harness) -> None:
    today = Timeframe.D1.floor(now_ms())
    days = [
        candle(0, tf=Timeframe.D1).model_copy(update={"time": today - i * 86_400_000})
        for i in range(1, 15)
    ]
    put(api, *days)  # every one of them closed
    bars = get(api, "/v1/resample", **BTC, interval="1w", limit=3)["candles"]
    monday = today - (today // 86_400_000 + 3) % 7 * 86_400_000
    assert all((bar["time"] - monday) % (7 * 86_400_000) == 0 for bar in bars)
    assert [bar["closed"] for bar in bars if bar["time"] < monday] == [True] * sum(
        bar["time"] < monday for bar in bars
    )
    assert not any(bar["closed"] for bar in bars if bar["time"] == monday)


@pytest.mark.parametrize("interval", ["", "0m", "7", "1y", "-1m", "367d", "1.5h", "99999w", "1m\n"])
def test_bad_intervals_are_refused(api: Harness, interval: str) -> None:
    get(api, "/v1/resample", 422, **BTC, interval=interval)


def test_ranges_too_expensive_to_read_are_refused(api: Harness) -> None:
    get(api, "/v1/resample", 422, **BTC, interval="1m", start=0, end=1001 * MINUTE)
    # 1439 minutes only divide into single minutes: 1.4 million of them.
    get(api, "/v1/resample", 422, **BTC, interval="1439m", limit=1000)
    get(api, "/v1/summary", 422, **BTC, start=MINUTE, end=300 * 86_400_000)
    get(api, "/v1/gaps", 422, **BTC, start=0, end=32 * 86_400_000)
    get(api, "/v1/volume-profile", 422, **BTC, start=0, end=86_400_001)


def test_summary_is_one_bar_for_the_whole_range(api: Harness) -> None:
    put(api, candle(0, o="100", h="120", c="110", volume="1"), candle(10, c="105", volume="3"))
    body = get(api, "/v1/summary", **BTC, start=to_ms(at(0, 30)), end=to_ms(at(10, 1)))
    assert (body["start"], body["end"]) == (to_ms(at(0)), to_ms(at(11)))
    assert (body["change"], body["change_percent"]) == ("5", "5.0000")
    assert (body["bar"]["high"], body["bar"]["volume"]) == ("120", "4")
    assert body["bar"]["vwap"] == "106.25"
    get(api, "/v1/summary", 404, **BTC, start=0, end=MINUTE)


def test_trades_page_forward_from_a_time(api: Harness) -> None:
    for i in range(5):
        t = trade(at(0, i), trade_id=i)
        api.store.trades[t.key] = t
    seen, cursor = [], None
    while True:
        extra = {"start": to_ms(at(0, 1))} if cursor is None else {"cursor": cursor}
        page = get(api, "/v1/trades", **BTC, limit=2, **extra)
        seen += [t["trade_id"] for t in page["trades"]]
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert seen == ["1", "2", "3", "4"]


def test_trades_by_side_and_size_keep_the_plain_answer(api: Harness) -> None:
    for i, (side, qty) in enumerate([(Side.BUY, "1"), (Side.SELL, "9"), (Side.BUY, "9")]):
        t = trade(at(0, i), "100", qty, trade_id=i, side=side)
        api.store.trades[t.key] = t
    body = get(api, "/v1/trades", **BTC, side="buy", min_notional="900")
    assert body.keys() == {"symbol", "trades"}
    assert [t["trade_id"] for t in body["trades"]] == ["2"]


@pytest.mark.parametrize(
    "bad",
    [
        {"cursor": "%%%"},
        {"cursor": "WzEsMiwzXQ=="},
        {"cursor": base64.urlsafe_b64encode(b'["2026-01-01T00:00:00+00:00","\\u0000","x"]')},
        {"cursor": base64.urlsafe_b64encode(b'["2026-01-01T00:00:00+00:00","\\ud800","x"]')},
        {"min_notional": "-1"},
        {"min_notional": "NaN"},
        {"side": "both"},
        {"from": "5", "to": "5"},
    ],
)
def test_bad_trade_queries_are_refused(api: Harness, bad: dict[str, Any]) -> None:
    assert api.client.get("/v1/trades", params={**BTC, **bad}).status_code == 422


def recent(minutes_ago: int, close: str, symbol: str = "BTC-USDT") -> Any:
    time = Timeframe.M1.floor(now_ms()) - minutes_ago * MINUTE
    return candle(0, o=close, c=close, h=close, lo=close).model_copy(
        update={"time": time, "symbol": symbol}
    )


def test_ticker_over_another_window(api: Harness) -> None:
    put(api, recent(180, "50"), recent(30, "100"), recent(1, "110"))
    assert get(api, "/v1/ticker", **BTC)["change_percent"] == "120.0000"
    assert get(api, "/v1/ticker", **BTC, window="1h")["change_percent"] == "10.0000"
    get(api, "/v1/ticker", 422, **BTC, window="8d")


def test_tickers_can_list_the_top_movers(api: Harness) -> None:
    put(api, recent(9, "100"), recent(1, "101"))
    put(api, recent(9, "100", "ETH-USDT"), recent(1, "109", "ETH-USDT"))
    body = get(api, "/v1/tickers", sort="change_percent", limit=1)
    assert [t["symbol"] for t in body["tickers"]] == ["ETH-USDT"]
    assert [t["symbol"] for t in get(api, "/v1/tickers")["tickers"]] == ["BTC-USDT", "ETH-USDT"]


def test_gaps_are_ranges_of_missing_minutes(api: Harness) -> None:
    put(api, candle(0), candle(1), candle(4), candle(6))
    body = get(api, "/v1/gaps", **BTC, start=to_ms(at(0)), end=to_ms(at(7)))
    assert body["missing"] == 3
    assert body["gaps"] == [
        {"start": to_ms(at(2)), "end": to_ms(at(4)), "minutes": 2},
        {"start": to_ms(at(5)), "end": to_ms(at(6)), "minutes": 1},
    ]


def test_the_minute_in_progress_is_not_a_gap(api: Harness) -> None:
    put(api, recent(3, "1"), recent(2, "1"))
    assert get(api, "/v1/gaps", **BTC)["missing"] == 0


def test_indicators_line_up_with_their_candles(api: Harness) -> None:
    put(api, *(candle(m, c=str(100 + m), h="200") for m in range(10)))
    query = {**BTC, "tf": "1m", "end": to_ms(at(60)), "limit": 2}
    body = get(api, "/v1/indicators", name=["sma:3", "bb"], **query)
    assert [p["close"] for p in body["points"]] == ["108", "109"]
    assert [p["values"]["sma:3"] for p in body["points"]] == ["107", "108"]
    assert body["points"][0]["values"]["bb:20:2:upper"] is None
    get(api, "/v1/indicators", 422, name="nope", **query)
    get(api, "/v1/indicators", 422, **query)
    get(api, "/v1/indicators", 422, name=["sma"] * 11, **query)


def test_volume_profile_names_the_busiest_level(api: Harness) -> None:
    for i, (price, qty) in enumerate([("100", "1"), ("110", "7"), ("120", "2")]):
        t = trade(at(0), price, qty, trade_id=i)
        api.store.trades[t.key] = t
    span = {"start": to_ms(at(0)), "end": to_ms(at(5))}
    body = get(api, "/v1/volume-profile", **BTC, bins=4, **span)
    assert [level["volume"] for level in body["levels"]] == ["1", "0", "7", "2"]
    assert body["point_of_control"]["low"] == "110"
    get(api, "/v1/volume-profile", 422, **BTC, bins=201, **span)


def test_tradingview_reads_config_symbols_and_history(api: Harness) -> None:
    put(api, *(candle(m, c="105.125") for m in range(6)))
    put(api, candle(0, tf=Timeframe.D1, c="105.125"))
    assert "1W" in get(api, "/udf/config")["supported_resolutions"]
    assert abs(get(api, "/udf/time") - now_ms() / 1000) < 5
    assert get(api, "/udf/symbols", symbol="X:BTC-USDT")["pricescale"] == 1000
    assert [s["symbol"] for s in get(api, "/udf/search", query="eth")] == ["ETH-USDT"]

    span = {"start": to_ms(at(0)) // 1000, "end": to_ms(at(6)) // 1000}
    body = get(api, "/udf/history", **BTC, resolution="1", **span)
    assert body["s"] == "ok"
    assert body["t"] == [to_ms(at(m)) // 1000 for m in range(6)]
    assert body["c"] == [105.125] * 6
    last = get(api, "/udf/history", **BTC, resolution="1", countback=2, **span)
    assert last["t"] == body["t"][-2:]


def test_tradingview_is_told_where_older_data_ends(api: Harness) -> None:
    put(api, candle(0))
    span = {"start": to_ms(at(100)) // 1000, "end": to_ms(at(200)) // 1000}
    body = get(api, "/udf/history", **BTC, resolution="1", **span)
    assert body == {"s": "no_data", "nextTime": to_ms(at(0)) // 1000}
    get(api, "/udf/history", 422, **BTC, resolution="7", **span)


def test_the_new_endpoints_want_the_key_too() -> None:
    for api in harness(MemoryStore(), api_key="secret"):
        for path in ("/v1/resample", "/v1/indicators", "/v1/trades", "/udf/config"):
            assert api.client.get(path).status_code == 401
