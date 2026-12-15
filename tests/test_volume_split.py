"""Buy and sell volume per candle: the taker's side, or unknown."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest

from mdp.aggregator import Aggregator
from mdp.backfill import parse_binance_klines, parse_kraken_ohlc
from mdp.schema import Candle, Side, Trade
from mdp.storage import Store
from mdp.storage.timescale import TimescaleStore, migrate
from mdp.timeframes import Timeframe, to_ms
from tests.conftest import DATABASE_URL
from tests.helpers import at, latest, trade
from tests.test_store import all_candles, candle

FIXTURES = Path(__file__).parent / "fixtures"
M1_AT_0 = ("BTC-USDT", Timeframe.M1, to_ms(at(0)))


def sell(seconds: float, qty: str, trade_id: int) -> Trade:
    return trade(at(0, seconds), qty=qty, trade_id=trade_id).model_copy(update={"side": Side.SELL})


def test_the_aggregator_splits_volume_by_the_takers_side() -> None:
    result = Aggregator().process([trade(at(0, 1), qty="3", trade_id=1), sell(2, "2", 2)])

    built = latest(result.candles)[M1_AT_0]
    assert (built.volume, built.buy_volume, built.sell_volume) == (
        Decimal(5),
        Decimal(3),
        Decimal(2),
    )
    wire = json.loads(built.model_dump_json())
    assert (wire["buy_volume"], wire["sell_volume"]) == ("3", "2")


def test_the_split_survives_a_checkpoint() -> None:
    first = Aggregator()
    first.process([trade(at(0, 1), qty="3", trade_id=1)])
    second = Aggregator()
    second.restore_state("BTC-USDT", json.loads(json.dumps(first.export_state("BTC-USDT"))))

    built = latest(second.process([sell(2, "2", 2)]).candles)[M1_AT_0]

    assert (built.buy_volume, built.sell_volume) == (Decimal(3), Decimal(2))


def test_a_checkpoint_from_before_the_split_leaves_it_unknown() -> None:
    first = Aggregator()
    first.process([trade(at(0, 1), qty="3", trade_id=1)])
    state = first.export_state("BTC-USDT")
    assert state is not None
    for builder in state["open"]:
        del builder["buy_volume"]
    second = Aggregator()
    second.restore_state("BTC-USDT", state)

    built = latest(second.process([sell(2, "2", 2)]).candles)[M1_AT_0]

    assert (built.volume, built.buy_volume, built.sell_volume) == (Decimal(5), None, None)


def test_binance_klines_carry_the_taker_buy_volume_and_kraken_cannot() -> None:
    rows = json.loads((FIXTURES / "binance_klines.json").read_text(encoding="utf-8"))
    ohlc = json.loads((FIXTURES / "kraken_ohlc.json").read_text(encoding="utf-8"))["result"]

    first = parse_binance_klines("BTC-USDT", rows, end_ms=rows[-1][0])[0]
    kraken = parse_kraken_ohlc("BTC-USD", ohlc, 1_790_445_600_000, 1_790_445_660_000)[0]

    assert first.buy_volume == Decimal(rows[0][9])
    assert (kraken.buy_volume, kraken.sell_volume) == (None, None)


def split(minute: int, buy: str | None) -> Candle:
    return candle(minute).model_copy(update={"buy_volume": None if buy is None else Decimal(buy)})


async def test_the_store_keeps_the_split_and_rollup_needs_all_of_it(store: Store) -> None:
    async with store.transaction() as tx:
        await tx.upsert_candles([split(0, "1.5"), split(1, "0.5"), split(5, "1"), split(6, None)])

    await store.rollup("BTC-USDT", Timeframe.M5, to_ms(at(0)), to_ms(at(10)))

    assert [c.buy_volume for c in await all_candles(store)][:2] == [Decimal("1.5"), Decimal("0.5")]
    fives = await all_candles(store, Timeframe.M5)
    assert [(c.buy_volume, c.sell_volume) for c in fives] == [
        (Decimal(2), Decimal(2)),
        (None, None),
    ]


@pytest.mark.timescale
async def test_migrate_adds_the_column_to_an_existing_table(timescale: TimescaleStore) -> None:
    async with timescale.transaction() as tx:
        await tx.upsert_candles([candle(0)])
    async with await psycopg.AsyncConnection.connect(DATABASE_URL, autocommit=True) as conn:
        await conn.execute("ALTER TABLE candles DROP COLUMN buy_volume")

    await migrate(DATABASE_URL)

    [old] = await all_candles(timescale)
    assert old.buy_volume is None
