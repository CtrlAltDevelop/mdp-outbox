"""30m/2h, VWAP, Bybit, trades, tickers, CSV, pagination, purge and JSON status."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from decimal import Decimal

import httpx
import pytest
import redis.asyncio as aioredis

from mdp import dlq, status
from mdp.aggregation import AggregationService
from mdp.aggregator import Aggregator
from mdp.backfill import BybitKlines
from mdp.cli import build_source, kline_source, parse_args
from mdp.config import Settings
from mdp.normalizer import Rejected, RejectReason
from mdp.schema import Side, Trade
from mdp.sources import bybit
from mdp.sources.engine import DEFAULT_FORMAT
from mdp.sources.ws import WebSocketFeed
from mdp.storage import Store
from mdp.storage.memory import MemoryStore
from mdp.streams import DLQ_STREAM, encode_trade, trade_channel, trades_stream
from mdp.timeframes import Timeframe, to_ms
from tests.helpers import at, trade
from tests.test_api import Harness, candle, harness

SYMBOLS = {"BTCUSDT": "BTC-USDT"}
FRAME = json.dumps(
    {
        "topic": "publicTrade.BTCUSDT",
        "type": "snapshot",
        "ts": 1672304486868,
        "data": [
            {
                "T": 1672304486865,
                "s": "BTCUSDT",
                "S": "Sell",
                "v": "0.001",
                "p": "16578.50",
                "i": "2290000000061240350",
                "BT": False,
            }
        ],
    }
)


@pytest.fixture
def api() -> Iterator[Harness]:
    store = MemoryStore()
    rows = [candle(0, "100"), candle(1, "101"), candle(4, "104")]
    store.candles.update({c.key: c for c in rows})
    yield from harness(store)


def test_new_timeframes_are_built_live() -> None:
    result = Aggregator().process([trade(at(31), trade_id=1)])

    built = {c.tf: c.time for c in result.candles}
    assert built[Timeframe.M30] == to_ms(at(30))
    assert built[Timeframe.H2] == to_ms(at(0))


def test_vwap_is_quote_over_base_and_absent_without_volume() -> None:
    built = Aggregator().process([trade(at(0), "100", "1", 1), trade(at(0, 1), "200", "3", 2)])

    assert built.candles[0].vwap == Decimal("175")
    empty = built.candles[0].model_copy(update={"volume": Decimal(0)})
    assert empty.model_dump(mode="json")["vwap"] is None


def test_bybit_frames_map_onto_trades() -> None:
    [first] = bybit.parse_message(FRAME, SYMBOLS)

    assert isinstance(first, Trade)
    assert (first.trade_id, first.side) == ("BTCUSDT:2290000000061240350", Side.SELL)
    assert (first.price, first.qty) == (Decimal("16578.50"), Decimal("0.001"))
    assert bybit.parse_message('{"success":true,"op":"ping"}', SYMBOLS) == []


@pytest.mark.parametrize(
    "raw",
    [
        "not json",
        '{"success":false,"ret_msg":"bad topic"}',
        '{"topic":"publicTrade.BTCUSDT","data":[{}]}',
    ],
)
def test_bad_bybit_frames_become_rejections(raw: str) -> None:
    [event] = bybit.parse_message(raw, SYMBOLS)

    assert isinstance(event, Rejected)


def test_bybit_subscribes_ten_topics_at_a_time_and_is_configurable() -> None:
    requests = bybit.subscribe_messages([f"A{i}-USDT" for i in range(23)])
    assert [len(json.loads(r)["args"]) for r in requests] == [10, 10, 3]
    assert build_source(Settings(source="bybit")).name == "bybit"
    assert kline_source(Settings(repair_source="bybit"), httpx.AsyncClient()).name == "bybit"
    [event] = dlq.decode("bybit", FRAME, ["BTC-USDT"], DEFAULT_FORMAT)
    assert isinstance(event, Trade)


async def test_bybit_klines_are_paged_and_ordered() -> None:
    asked: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        start, end = int(request.url.params["start"]), int(request.url.params["end"])
        asked.append(start)
        rows = [[str(t), "1", "2", "1", "2", "3", "5"] for t in range(start, end + 1, 60_000)]
        return httpx.Response(200, json={"retCode": 0, "result": {"list": rows[::-1]}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        candles = await BybitKlines(http).klines("BTC-USDT", 0, 1_500 * 60_000)

    assert asked == [0, 60_000_000]
    assert [c.time for c in candles] == list(range(0, 1_500 * 60_000, 60_000))
    assert (candles[0].quote_volume, candles[0].trades) == (Decimal(5), 0)


async def test_a_bybit_error_is_raised() -> None:
    transport = httpx.MockTransport(
        lambda _: httpx.Response(200, json={"retCode": 10001, "retMsg": "bad"})
    )
    async with httpx.AsyncClient(transport=transport) as http:
        with pytest.raises(RuntimeError, match="bad"):
            await BybitKlines(http).klines("BTC-USDT", 0, 60_000)


async def test_the_feed_sends_its_heartbeat() -> None:
    sent: list[str] = []
    beaten = asyncio.Event()

    class Socket:
        async def send(self, message: str) -> None:
            sent.append(message)
            beaten.set()

        async def recv(self) -> str:
            await beaten.wait()
            return "frame"

    @asynccontextmanager
    async def connector(url: str) -> AsyncIterator[Socket]:
        yield Socket()

    feed = WebSocketFeed("ws://x", heartbeat="ping", heartbeat_every_s=0, connector=connector)
    messages = feed.messages()

    assert await anext(messages) == "frame"
    assert sent[0] == "ping"
    await messages.aclose()  # type: ignore[attr-defined]


async def test_recent_trades_are_the_newest_oldest_first(store: Store) -> None:
    async with store.transaction() as tx:
        await tx.insert_trades([trade(at(0, i), trade_id=i) for i in (3, 1, 2)])

    rows = await store.recent_trades("BTC-USDT", 2)

    assert [t.trade_id for t in rows] == ["2", "3"]


def test_trades_endpoint(api: Harness) -> None:
    api.store.trades = {trade(at(0)).key: trade(at(0))}

    body = api.client.get("/v1/trades", params={"symbol": "BTC-USDT"}).json()

    assert [t["trade_id"] for t in body["trades"]] == ["1"]
    assert api.client.get("/v1/trades", params={"symbol": "NO-PE"}).status_code == 404
    assert (
        api.client.get("/v1/trades", params={"symbol": "BTC-USDT", "limit": 1001}).status_code
        == 422
    )


def test_tickers_lists_the_symbols_that_traded(
    api: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    read = api.store.day_stats

    async def whole_history(symbols: list[str], start_ms: int, end_ms: int) -> object:
        return await read(symbols, 0, to_ms(at(60)))

    monkeypatch.setattr(api.store, "day_stats", whole_history)

    [only] = api.client.get("/v1/tickers").json()["tickers"]

    assert (only["symbol"], only["last"]) == ("BTC-USDT", "104")


def test_the_new_endpoints_need_the_api_key() -> None:
    for client in harness(MemoryStore(), api_key="secret"):
        assert client.client.get("/v1/tickers").status_code == 401
        assert client.client.get("/v1/trades?symbol=BTC-USDT").status_code == 401


RANGE = {"symbol": "BTC-USDT", "tf": "1m", "from": str(to_ms(at(0))), "to": str(to_ms(at(10)))}


@pytest.mark.parametrize(("fill", "minutes"), [(None, [0, 1, 4]), ("flat", [0, 1, 2, 3, 4])])
def test_cursor_pages_cover_the_range_once(
    api: Harness, fill: str | None, minutes: list[int]
) -> None:
    params: dict[str, str] = RANGE | {"limit": "2"} | ({"fill": fill} if fill else {})
    seen: list[int] = []
    while True:
        body = api.client.get("/v1/candles", params=params).json()
        seen += [c["time"] for c in body["candles"]]
        if body["next_cursor"] is None:
            break
        params["cursor"] = str(body["next_cursor"])

    assert seen == [to_ms(at(m)) for m in minutes]


def test_an_out_of_range_cursor_is_refused(api: Harness) -> None:
    response = api.client.get("/v1/candles", params=RANGE | {"cursor": str(10**20)})

    assert response.status_code == 422


def test_candles_as_csv(api: Harness) -> None:
    response = api.client.get(
        "/v1/candles", params=RANGE | {"format": "csv", "limit": "3", "fill": "flat"}
    )

    header, *rows = response.text.splitlines()
    assert response.headers["content-type"].startswith("text/csv")
    assert response.headers["x-next-cursor"] == str(to_ms(at(3)))
    assert header.split(",")[-3:] == ["trades", "closed", "filled"]
    assert rows[0].split(",")[:2] == [str(to_ms(at(0))), "100"]
    assert rows[2].endswith(",0,true,true")


def test_live_trades_channel(api: Harness) -> None:
    channel = trade_channel("BTC-USDT")
    with api.client.websocket_connect("/v1/ws") as socket:
        socket.send_json({"op": "subscribe", "channel": channel})
        assert socket.receive_json() == {"op": "subscribed", "channel": channel}
        api.publisher.publish(channel, '[{"price":"1"}]')
        assert socket.receive_json() == {"channel": channel, "data": [{"price": "1"}]}


async def test_the_aggregator_publishes_new_trades_once(redis: aioredis.Redis) -> None:
    pubsub = redis.pubsub()
    await pubsub.subscribe(trade_channel("BTC-USDT"))
    for t in (trade(at(0), trade_id=1), trade(at(0, 1), trade_id=2), trade(at(0), trade_id=1)):
        await redis.xadd(trades_stream(t.symbol), encode_trade(t))  # type: ignore[arg-type]
    service = AggregationService(redis, MemoryStore(), ["BTC-USDT"], idle_grace_ms=None)
    await service.start()
    while await service.poll():
        pass

    read = [await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2) for _ in range(5)]
    frames = [[t["trade_id"] for t in json.loads(m["data"])] for m in read if m]
    await pubsub.aclose()

    assert frames == [["1", "2"]]


async def dead(redis: aioredis.Redis, reason: str, ms: int) -> None:
    await redis.xadd(DLQ_STREAM, {"reason": reason}, id=f"{ms}-0")


@pytest.mark.parametrize(
    ("reason", "older_than_ms", "left"),
    [
        (RejectReason.LATE, None, [b"2000-0"]),
        (None, 5_000, [b"9000-0"]),
        (RejectReason.LATE, 5_000, [b"2000-0", b"9000-0"]),
    ],
)
async def test_purge(
    redis: aioredis.Redis,
    reason: RejectReason | None,
    older_than_ms: int | None,
    left: list[bytes],
) -> None:
    for name, ms in (("late", 1000), ("malformed", 2000), ("late", 9000)):
        await dead(redis, name, ms)

    removed = await dlq.purge(redis, reason=reason, older_than_ms=older_than_ms, now_ms=10_000)

    assert [i for i, _ in await redis.xrange(DLQ_STREAM) or []] == left
    assert removed == 3 - len(left)


async def test_purge_never_deletes_everything_by_accident(redis: aioredis.Redis) -> None:
    with pytest.raises(ValueError, match="reason or an age"):
        await dlq.purge(redis)
    for argv in (["dlq", "purge"], ["dlq", "purge", "--older-than", "0d"]):
        with pytest.raises(SystemExit):
            parse_args(argv)
    assert parse_args(["dlq", "purge", "--older-than", "2h"]).older_than == 7_200_000


def test_status_as_json() -> None:
    report = status.Report(
        [status.SymbolStatus("BTC-USDT", 5, 0, 0, 1, 1, {"late": 2})], {"X-Y": {"future": 1}}
    )

    data = json.loads(status.to_json(report))

    assert data["symbols"][0]["dead_letters"] == {"late": 2}
    assert data["other_dead_letters"] == {"X-Y": {"future": 1}}
    assert parse_args(["status", "--json"]).json
