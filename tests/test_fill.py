"""``fill=flat``: opt-in, marked, and only between two real candles."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

from mdp.storage.memory import MemoryStore
from mdp.timeframes import to_ms
from tests.helpers import at
from tests.test_api import Harness, candle, harness


@pytest.fixture
def api() -> Iterator[Harness]:
    store = MemoryStore()
    # 10:01, 10:02 and 10:04..10:05 have no trades.
    rows = [candle(0, "100"), candle(3, "103"), candle(6, "106")]
    store.candles.update({c.key: c for c in rows})
    yield from harness(store)


def get(api: Harness, start: int, end: int, **extra: Any) -> Any:
    params: dict[str, Any] = {"symbol": "BTC-USDT", "tf": "1m", "from": to_ms(at(start))}
    return api.client.get("/v1/candles", params={**params, "to": to_ms(at(end)), **extra}).json()


def minutes(body: Any) -> list[int]:
    return [(c["time"] - to_ms(at(0))) // 60_000 for c in body["candles"]]


def test_gaps_stay_gaps_by_default(api: Harness) -> None:
    body = get(api, 0, 10)

    assert minutes(body) == [0, 3, 6]
    assert "filled" not in body


def test_flat_fill_repeats_the_previous_close_and_says_which(api: Harness) -> None:
    body = get(api, 0, 10, fill="flat")

    assert minutes(body) == [0, 1, 2, 3, 4, 5, 6]  # nothing after the newest real candle
    assert body["filled"] == [to_ms(at(m)) for m in (1, 2, 4, 5)]
    flat = body["candles"][1]
    assert (flat["open"], flat["high"], flat["low"], flat["close"]) == ("100",) * 4
    assert (flat["volume"], flat["buy_volume"], flat["trades"]) == ("0", "0", 0)


def test_flat_fill_looks_beyond_both_ends_of_the_window(api: Harness) -> None:
    body = get(api, 4, 6, fill="flat")

    assert minutes(body) == [4, 5]
    assert [c["close"] for c in body["candles"]] == ["103", "103"]


def test_nothing_is_invented_before_history(api: Harness) -> None:
    assert minutes(get(api, -3, 2, fill="flat")) == [0, 1]


def test_the_limit_counts_filled_candles(api: Harness) -> None:
    assert minutes(get(api, 0, 10, fill="flat", limit=3)) == [0, 1, 2]


def test_an_unknown_fill_is_refused(api: Harness) -> None:
    response = api.client.get(
        "/v1/candles", params={"symbol": "BTC-USDT", "tf": "1m", "fill": "linear"}
    )

    assert response.status_code == 422
