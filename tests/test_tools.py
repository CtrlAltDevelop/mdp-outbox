"""The operator commands: export, import, verify, gaps, check, tail, repair, migrate."""

from __future__ import annotations

import argparse
import asyncio
import io
import json
import logging
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest
import redis.asyncio as aioredis

from mdp import cli, tools, transfer, verify
from mdp.aggregator import Aggregator
from mdp.backfill import MinuteWriter
from mdp.cli import parse_args
from mdp.config import Settings
from mdp.logs import JsonFormatter
from mdp.schema import Candle, Side, Trade
from mdp.storage import Store
from mdp.storage.memory import MemoryStore
from mdp.storage.timescale import TimescaleStore, migrate
from mdp.streams import candle_channel
from mdp.timeframes import Timeframe, to_ms
from tests.conftest import DATABASE_URL, REDIS_URL, TIMESCALE_UP
from tests.helpers import at, trade
from tests.test_store import candle

SYMBOL = "BTC-USDT"
HOUR = 3_600_000
START, END = to_ms(at(0)), to_ms(at(60))


async def put(store: Store, candles: Iterable[Candle], trades: Iterable[Trade] = ()) -> None:
    async with store.transaction() as tx:
        await tx.upsert_candles(list(candles))
        await tx.insert_trades(list(trades))


def writer(store: Store) -> MinuteWriter:
    return MinuteWriter(store, clock_ms=lambda: to_ms(at(600)))


async def exported(store: Store, *, as_csv: bool, what: str = "candles") -> str:
    out = io.StringIO()
    if what == "trades":
        trades = transfer.stored_trades(store, SYMBOL, START, END)
        await transfer.write(trades, transfer.TRADE_COLUMNS, out, as_csv=as_csv)
    else:
        candles = transfer.stored_candles(store, SYMBOL, Timeframe.M1, START, END)
        await transfer.write(candles, transfer.CANDLE_COLUMNS, out, as_csv=as_csv)
    return out.getvalue()


@pytest.mark.parametrize("as_csv", [True, False])
async def test_an_export_can_be_imported_and_rebuilds_the_rest(
    store: Store, as_csv: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(transfer, "_PAGE", 7)  # several pages
    minutes = [candle(m, c=f"100.{m:020d}") for m in range(20)]
    await put(store, [*minutes, candle(20, closed=False)])
    text = await exported(store, as_csv=as_csv)

    copy = MemoryStore()
    for _ in range(2):  # again changes nothing
        assert await transfer.load(writer(copy), transfer.read_candles(io.StringIO(text))) == (
            20,
            0,
        )

    assert await copy.get_candles(SYMBOL, Timeframe.M1, START, END, 100) == minutes
    [quarter, _] = await copy.get_candles(SYMBOL, Timeframe.M15, START, END, 100)
    assert (quarter.trades, quarter.close) == (45, minutes[14].close)


async def test_exported_trades_make_the_candles_the_live_path_made(store: Store) -> None:
    trades = [
        trade(at(m // 3, m % 3), f"{100 + m % 7}.5", "0.1", m, side=list(Side)[m % 2])
        for m in range(30)
    ]
    live = Aggregator(allowed_lateness_ms=0)
    live.observe(trades)
    live.apply(trades)
    live.advance(to_ms(at(30)), 0)
    expected = [c for c in live.flush() if c.tf is Timeframe.M1]
    await put(store, [], trades)

    for as_csv in (True, False):
        text = await exported(store, as_csv=as_csv, what="trades")
        twice = [t for t in transfer.read_trades(io.StringIO(text)) for _ in range(2)]
        assert list(transfer.candles_from_trades(twice)) == expected


def test_a_plain_file_from_elsewhere_can_be_imported() -> None:
    text = "time,open,high,low,close,volume,quote_volume,trades,note\n60000,1,3,0.5,2,10,20,4,x\n"
    [got] = transfer.read_candles(io.StringIO(text), "ETH-USDT")
    assert (got.symbol, got.time, got.high, got.buy_volume) == (
        "ETH-USDT",
        60_000,
        Decimal(3),
        None,
    )
    [one] = transfer.read_trades(
        io.StringIO(
            '{"trade_id":"1","price":1.1,"qty":2,"side":"buy","ts_exchange":"2026-01-01T00:00:00Z"}'
        ),
        SYMBOL,
    )
    assert (one.source, one.price) == ("import", Decimal("1.1"))  # not the nearest float


GOOD = {"symbol": SYMBOL, "time": 60_000, "open": 1, "high": 3, "low": 1, "close": 2}
GOOD |= {"volume": 5, "quote_volume": 9, "trades": 4}


@pytest.mark.parametrize(
    ("change", "complaint"),
    [
        ({"time": 61_000}, "start of a minute"),
        ({"high": "1.5"}, "low and high around"),
        ({"low": -1}, "positive"),
        ({"open": "NaN"}, "line 2: open"),
        ({"volume": -5}, "negative"),
        ({"buy_volume": 6}, "part of `volume`"),
        ({"tf": "1h"}, "import 1m candles"),
        ({"symbol": "BTCUSDT"}, "BASE-QUOTE"),
        ({"trades": "many"}, "line 2: trades"),
    ],
)
def test_bad_candles_stop_the_import(change: dict[str, Any], complaint: str) -> None:
    text = f"{json.dumps(GOOD)}\n{json.dumps(GOOD | change)}\n"
    with pytest.raises(transfer.BadFileError, match=complaint):
        list(transfer.read_candles(io.StringIO(text)))


@pytest.mark.parametrize("text", ['{"a":', "{}\n[1]\n", "{}", "a,b\n1,2\n", '{"a":' * 100_000])
def test_a_broken_file_is_named_by_line(text: str) -> None:
    with pytest.raises(transfer.BadFileError, match=r"^line \d+: "):
        list(transfer.read_trades(io.StringIO(text), SYMBOL))


def test_unsorted_trades_are_refused() -> None:
    trades = [trade(at(1), trade_id=1), trade(at(0), trade_id=2)]
    with pytest.raises(transfer.BadFileError, match="sorted"):
        list(transfer.candles_from_trades(trades))


async def test_an_import_leaves_the_open_minutes_to_the_live_path(store: Store) -> None:
    async with store.transaction() as tx:
        await tx.save_states({SYMBOL: {"watermark": to_ms(at(2, 30)), "open": []}})
    rows = [candle(0), candle(0, c="107"), candle(1), candle(2), candle(3)]
    assert await transfer.load(writer(store), rows) == (2, 2)
    first, *_ = await store.get_candles(SYMBOL, Timeframe.M1, START, END, 10)
    assert first.close == 107


async def found(store: Store) -> list[verify.Difference]:
    return [d async for found in verify.differences(store, SYMBOL, START, END) for d in found]


async def test_verify_finds_and_fixes_what_does_not_add_up(store: Store) -> None:
    await transfer.load(writer(store), [candle(m) for m in range(60)])
    assert await found(store) == []

    wrong = candle(0, tf=Timeframe.H1, volume="1", trades=180)
    await put(store, [wrong, candle(61)])
    [difference] = [d for d in await found(store) if d.tf is Timeframe.H1]
    assert difference.time == START
    assert difference.problem.startswith("volume")

    await verify.fix(store, await found(store))
    assert await found(store) == []


# The commands themselves, against the real services.

needs_services = pytest.mark.skipif(
    not (TIMESCALE_UP and REDIS_URL), reason="TimescaleDB and Redis are needed"
)


def config(**values: Any) -> Settings:
    services: dict[str, Any] = {
        "database_url": DATABASE_URL,
        "redis_url": REDIS_URL,
        "symbols": SYMBOL,
    }
    return Settings(**(services | values))


async def run(*argv: str, **values: Any) -> None:
    await cli.command(parse_args(argv), config(**values))


@needs_services
@pytest.mark.timescale
async def test_the_commands(
    timescale: TimescaleStore,
    redis: aioredis.Redis,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    where = ("--from", "2026-09-24T10:00:00Z", "--to", str(END))
    file = tmp_path / "candles.csv"
    file.write_text(
        "time,open,high,low,close,volume,quote_volume,trades\n"
        + "".join(f"{to_ms(at(m))},1,1,1,1,1,1,1\n" for m in range(60) if m not in (7, 8))
    )
    await run("import", "candles", str(file), "--symbol", "btc-usdt")
    assert capsys.readouterr().out == "58 minutes stored\n"

    await run("export", "candles", SYMBOL, "--tf", "1h", "--format", "ndjson", *where)
    assert json.loads(capsys.readouterr().out)["trades"] == 58

    await run("gaps", *where)
    assert capsys.readouterr().out == (
        "BTC-USDT 2026-09-24T10:07:00+00:00 2026-09-24T10:09:00+00:00 2\n"
    )

    await put(timescale, [candle(0, tf=Timeframe.H1)])
    with pytest.raises(SystemExit) as failed:
        await run("verify", *where)
    assert failed.value.code == 1
    assert "BTC-USDT 1h 2026-09-24T10:00:00+00:00: open" in capsys.readouterr().out
    await run("verify", "--fix", *where)
    await run("verify", *where)

    with pytest.raises(SystemExit) as failed:
        await run("check")
    assert "nothing aggregated yet" in capsys.readouterr().out
    async with timescale.transaction() as tx:
        await tx.save_states({SYMBOL: {"watermark": to_ms(at(60)), "open": []}})
    with pytest.raises(SystemExit):
        await run("check", "--max-age", "1s")
    assert "s behind" in capsys.readouterr().out
    await run("check", "--max-age", "99999d")
    assert capsys.readouterr().out == "ok\n"

    file.write_text("{}")
    with pytest.raises(SystemExit, match="line 1"):
        await run("import", "trades", str(file))
    with pytest.raises(SystemExit, match="No such file"):
        await run("import", "trades", str(tmp_path / "missing"))
    with pytest.raises(SystemExit, match="must be before"):
        await run("gaps", "--from", str(END), "--to", str(START))


@needs_services
async def test_tail_prints_live_frames(
    redis: aioredis.Redis, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit, match="candles:BTC-USDT:1m"):
        await run("tail", "candles:XRP-USDT:1m")
    task = asyncio.create_task(run("tail", "candles:*:1m"))
    async with asyncio.timeout(5):
        while not await redis.publish(candle_channel(SYMBOL, Timeframe.M1), "frame"):  # noqa: ASYNC110
            await asyncio.sleep(0.01)
        while "frame" not in capsys.readouterr().out:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
    task.cancel()


@pytest.mark.parametrize("argv", [["gaps", "--from", "soon"], ["check", "--max-age", "5"]])
def test_bad_arguments_are_refused(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        parse_args(argv)


async def test_a_bad_backfill_range_is_an_error_message() -> None:
    with pytest.raises(SystemExit, match="not a timestamp"):
        await run("backfill", SYMBOL, "soon", "later")


async def test_repairing_once_goes_on_after_a_failed_symbol(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    store = MemoryStore()
    symbols = ["BTC-USDT", "ETH-USDT"]
    for symbol in symbols:
        rows = [candle(m).model_copy(update={"symbol": symbol}) for m in (0, 2)]
        await put(store, rows)
        async with store.transaction() as tx:
            await tx.save_states({symbol: {"watermark": to_ms(at(3)), "open": []}})

    def venue(request: httpx.Request) -> httpx.Response:
        if request.url.params["symbol"] == "BTCUSDT":
            return httpx.Response(400)
        row = [to_ms(at(1)), "1", "1", "1", "1", "1", 0, "1", 1, "1", "1", "0"]
        return httpx.Response(200, json=[row])

    @asynccontextmanager
    async def http(_: Settings) -> AsyncIterator[httpx.AsyncClient]:
        async with httpx.AsyncClient(transport=httpx.MockTransport(venue)) as client:
            yield client

    async def connect(_: str) -> MemoryStore:
        return store

    monkeypatch.setattr(TimescaleStore, "connect", connect)
    monkeypatch.setattr(cli, "venue_http", http)
    with pytest.raises(SystemExit) as failed:
        await run("repair", "--once", symbols=",".join(symbols), repair_source="binance")

    assert failed.value.code == 1
    out, err = capsys.readouterr()
    assert "ETH-USDT: 1 missing, 1 repaired" in out
    assert "BTC-USDT: failed" in err


async def policies() -> dict[str, str]:
    async with await psycopg.AsyncConnection.connect(DATABASE_URL, autocommit=True) as conn:
        cur = await conn.execute(
            "SELECT hypertable_name, config ->> 'drop_after' FROM timescaledb_information.jobs"
            " WHERE proc_name = 'policy_retention'"
        )
        return dict(await cur.fetchall())


@pytest.mark.timescale
async def test_retention_is_a_setting(timescale: TimescaleStore) -> None:
    assert await policies() == {"trades": "7 days"}
    try:
        await run("migrate", trade_retention_days=30, candle_retention_days=365)
        assert await policies() == {"trades": "30 days", "candles": "365 days"}
        await run("migrate")  # unset: as it was
        assert await policies() == {"trades": "30 days", "candles": "365 days"}
    finally:
        await migrate(DATABASE_URL, trade_days=7, candle_days=0)
    assert await policies() == {"trades": "7 days"}


def test_logs_can_be_json() -> None:
    try:
        raise ValueError("why")
    except ValueError as exc:
        record = logging.LogRecord(
            "mdp.x", logging.ERROR, "", 0, "two\n%s", ("lines",), (ValueError, exc, None)
        )
    line = JsonFormatter().format(record)
    assert "\n" not in line
    entry = json.loads(line)
    assert (entry["level"], entry["logger"], entry["message"]) == ("ERROR", "mdp.x", "two\nlines")
    assert "ValueError: why" in entry["exception"]


def test_every_tool_has_a_command() -> None:
    parser = argparse.ArgumentParser()
    tools.add_tools(parser.add_subparsers())
    assert callable(parser.parse_args(["webhook"]).run)


async def test_a_trade_export_covers_whole_minutes(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # A partial first or last minute would replace the full candle on import.
    store = MemoryStore()
    await put(store, [], [trade(at(0, 1), trade_id=1), trade(at(1, 59), trade_id=2)])

    @asynccontextmanager
    async def database(_: Settings) -> AsyncIterator[Store]:
        yield store

    monkeypatch.setattr(tools, "database", database)
    args = argparse.Namespace(
        what="trades",
        symbol=SYMBOL,
        format="jsonl",
        start=to_ms(at(0, 30)),
        end=to_ms(at(1, 30)),
    )
    await tools.export(Settings(), args)
    assert len(capsys.readouterr().out.splitlines()) == 2
