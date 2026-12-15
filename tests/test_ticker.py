"""GET /v1/ticker: the last 24 hours from the 1m candles."""

from __future__ import annotations

import time
from decimal import Decimal

from mdp.schema import Candle
from mdp.storage.memory import MemoryStore
from mdp.timeframes import Timeframe
from tests.test_api import harness

NOW_MINUTE = Timeframe.M1.floor(time.time_ns() // 1_000_000)


def candle(minutes_ago: int, ohlc: str, volume: str = "1") -> Candle:
    o, h, lo, c = ohlc.split()
    return Candle(
        symbol="BTC-USDT",
        tf=Timeframe.M1,
        time=NOW_MINUTE - minutes_ago * 60_000,
        open=Decimal(o),
        high=Decimal(h),
        low=Decimal(lo),
        close=Decimal(c),
        volume=Decimal(volume),
        quote_volume=Decimal(volume) * Decimal(c),
        trades=1,
        closed=minutes_ago > 0,
    )


def ticker(*candles: Candle, symbol: str = "BTC-USDT") -> tuple[int, dict[str, object]]:
    store = MemoryStore()
    store.candles.update({c.key: c for c in candles})
    [response] = [h.client.get("/v1/ticker", params={"symbol": symbol}) for h in harness(store)]
    return response.status_code, response.json()


def test_the_ticker_covers_the_last_24_hours() -> None:
    status, body = ticker(
        candle(25 * 60, "1 999 0.5 1", "100"),  # outside the window
        candle(120, "200 260 190 220", "1.5"),
        candle(0, "220 230 180 210", "2"),
    )

    assert status == 200
    assert body == {
        "symbol": "BTC-USDT",
        "time": NOW_MINUTE,
        "last": "210",
        "change": "10",
        "change_percent": "5.0000",
        "high": "260",
        "low": "180",
        "volume": "3.5",
        "quote_volume": "750.0",
    }


def test_no_trades_in_the_window_is_not_found() -> None:
    assert ticker(candle(25 * 60, "1 1 1 1"))[0] == 404


def test_an_unknown_symbol_is_not_found() -> None:
    assert ticker(symbol="DOGE-USDT")[0] == 404
