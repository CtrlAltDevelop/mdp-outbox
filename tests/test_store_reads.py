"""The reads behind the analytical endpoints, on the memory store and TimescaleDB alike."""

from __future__ import annotations

from decimal import Decimal

from mdp.schema import Candle, Side, Trade
from mdp.storage import Store, TradeFilter
from mdp.timeframes import Timeframe, to_ms
from tests.helpers import at, trade
from tests.test_store import candle

M1 = Timeframe.M1
D = Decimal


async def put_candles(store: Store, *candles: Candle) -> None:
    async with store.transaction() as tx:
        await tx.upsert_candles(candles)


async def put_trades(store: Store, *trades: Trade) -> None:
    async with store.transaction() as tx:
        await tx.insert_trades(trades)


async def test_newest_first_and_closed_only(store: Store) -> None:
    await put_candles(store, candle(0), candle(1), candle(2, closed=False))
    where = ("BTC-USDT", M1, to_ms(at(0)), to_ms(at(9)))

    newest = await store.get_candles(*where, 2, newest_first=True)
    closed = await store.get_candles(*where, 9, closed_only=True)
    both = await store.get_candles(*where, 1, closed_only=True, newest_first=True)

    assert [c.time for c in newest] == [to_ms(at(2)), to_ms(at(1))]
    assert [c.time for c in closed] == [to_ms(at(0)), to_ms(at(1))]
    assert [c.time for c in both] == [to_ms(at(1))]


async def test_latest_candles_of_several_symbols(store: Store) -> None:
    eth = candle(1).model_copy(update={"symbol": "ETH-USDT"})
    await put_candles(store, candle(0), candle(3), eth, candle(0, tf=Timeframe.H1))

    found = await store.latest_candles(["BTC-USDT", "ETH-USDT", "SOL-USDT"], M1)

    assert {s: c.time for s, c in found.items()} == {
        "BTC-USDT": to_ms(at(3)),
        "ETH-USDT": to_ms(at(1)),
    }


async def test_resample_into_any_width_from_any_origin(store: Store) -> None:
    await put_candles(
        store,
        candle(1, o="1", h="9", lo="1", c="5", volume="1", trades=1),
        candle(2, o="5", h="6", lo="2", c="3", volume="2", trades=2),
        candle(5, o="3", h="4", lo="3", c="4", volume="4", trades=4, closed=False),
    )

    bars = await store.resample(
        "BTC-USDT",
        M1,
        3 * 60_000,
        origin_ms=to_ms(at(1)),
        start_ms=to_ms(at(1)),
        end_ms=to_ms(at(7)),
    )

    first, second = bars
    assert (first.time, second.time) == (to_ms(at(1)), to_ms(at(4)))
    assert (first.open, first.high, first.low, first.close) == (D(1), D(9), D(1), D(3))
    assert (first.volume, first.quote_volume, first.trades) == (D(3), D(11), 3)
    assert (first.closed, second.closed) == (True, False)


async def test_trades_page_by_place_not_by_time_alone(store: Store) -> None:
    # Many trades share a millisecond, and ids of different lengths sort as numbers.
    trades = [trade(at(0), trade_id=i) for i in (9, 10, 11)] + [trade(at(1), trade_id=1)]
    await put_trades(store, *trades)

    seen: list[str] = []
    where = TradeFilter()
    while page := await store.get_trades("BTC-USDT", where, 2):
        seen += [t.trade_id for t in page]
        last = page[-1]
        where = TradeFilter(after=(last.ts_exchange, last.trade_id, last.source))

    assert seen == ["9", "10", "11", "1"]


async def test_trades_by_range_side_and_size(store: Store) -> None:
    await put_trades(
        store,
        trade(at(0), "100", "1", trade_id=1, side=Side.BUY),
        trade(at(1), "100", "5", trade_id=2, side=Side.SELL),
        trade(at(2), "100", "5", trade_id=3, side=Side.BUY),
        trade(at(3), "100", "5", trade_id=4, side=Side.BUY),
    )

    async def ids(limit: int = 9, *, newest: bool = False, **where: object) -> list[str]:
        found = await store.get_trades(
            "BTC-USDT",
            TradeFilter(**where),  # type: ignore[arg-type]
            limit,
            newest=newest,
        )
        return [t.trade_id for t in found]

    assert await ids(start_ms=to_ms(at(1)), end_ms=to_ms(at(3))) == ["2", "3"]
    assert await ids(side=Side.BUY) == ["1", "3", "4"]
    assert await ids(min_notional=D(500), side=Side.BUY) == ["3", "4"]
    assert await ids(1, newest=True, side=Side.SELL) == ["2"]


async def test_volume_profile_accounts_for_every_trade(store: Store) -> None:
    await put_trades(
        store,
        trade(at(0), "100", "1", trade_id=1, side=Side.BUY),
        trade(at(0), "104.9", "2", trade_id=2, side=Side.SELL),
        trade(at(0), "105", "4", trade_id=3, side=Side.BUY),
        trade(at(0), "110", "8", trade_id=4, side=Side.BUY),
        trade(at(9), "500", "1", trade_id=5),
    )
    window = (to_ms(at(0)), to_ms(at(5)))

    levels = await store.volume_profile("BTC-USDT", *window, 2)

    assert [(x.low, x.high, x.volume, x.buy_volume, x.trades) for x in levels] == [
        (D(100), D(105), D(3), D(1), 2),
        (D(105), D(110), D(12), D(12), 2),
    ]


async def test_volume_profile_of_one_price_and_of_nothing(store: Store) -> None:
    window = (to_ms(at(0)), to_ms(at(5)))
    assert await store.volume_profile("BTC-USDT", *window, 10) == []

    await put_trades(
        store, trade(at(0), "100", "1", trade_id=1), trade(at(1), "100", "2", trade_id=2)
    )
    [level] = await store.volume_profile("BTC-USDT", *window, 10)
    assert (level.low, level.high, level.volume) == (D(100), D(100), D(3))
