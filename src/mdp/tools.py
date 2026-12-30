"""Commands for operators: move data in and out, check it, and pass it on.

Each is one coroutine that ``add_tools`` hangs on its subparser as ``run``.
"""

from __future__ import annotations

import argparse
import contextlib
import logging
import sys
from collections.abc import AsyncIterator, Callable, Coroutine, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, TextIO

import httpx
import redis.asyncio as aioredis
from fastapi import HTTPException
from prometheus_client import start_http_server
from pydantic import BaseModel

from mdp import status, transfer, verify
from mdp.analytics import find_gaps
from mdp.backfill import MinuteWriter
from mdp.config import Settings
from mdp.params import DAY_MS, now_ms, parse_time
from mdp.storage.timescale import TimescaleStore
from mdp.subscriptions import RefusedError, expand_all
from mdp.timeframes import Timeframe, from_ms
from mdp.webhook import WebhookService

log = logging.getLogger(__name__)

type Tool = Callable[[Settings, argparse.Namespace], Coroutine[Any, Any, None]]

_AGE_UNITS = {"s": 1_000, "m": 60_000, "h": 3_600_000, "d": 86_400_000}


def parse_age(value: str) -> int:
    """``90s``, ``30m``, ``12h`` or ``7d`` as milliseconds."""
    number, unit = value[:-1], value[-1:]
    if unit not in _AGE_UNITS or not (number.isascii() and number.isdigit()) or int(number) == 0:
        raise argparse.ArgumentTypeError(f"not an age like 30m, 12h or 7d: {value!r}")
    return int(number) * _AGE_UNITS[unit]


@asynccontextmanager
async def database(settings: Settings) -> AsyncIterator[TimescaleStore]:
    store = await TimescaleStore.connect(settings.database_url)
    try:
        yield store
    finally:
        await store.close()


def _open(path: str) -> TextIO:
    try:
        return Path(path).open(encoding="utf-8", newline="")
    except OSError as exc:
        raise SystemExit(f"{path}: {exc.strerror}") from None


def _range(args: argparse.Namespace, default_ms: int) -> tuple[int, int]:
    """``--from`` and ``--to``, by default the last ``default_ms`` up to now."""
    end = now_ms() if args.end is None else args.end
    start = end - default_ms if args.start is None else args.start
    if start >= end:
        raise SystemExit("--from must be before --to")
    return start, end


async def export(settings: Settings, args: argparse.Namespace) -> None:
    start, end = _range(args, DAY_MS)
    if args.what == "trades":
        # Whole minutes: an import replaces each minute it has trades in.
        start, end = start - start % 60_000, end + -end % 60_000
    async with database(settings) as store:
        rows: AsyncIterator[Sequence[BaseModel]]
        columns: tuple[str, ...]
        if args.what == "trades":
            rows = transfer.stored_trades(store, args.symbol, start, end)
            columns = transfer.TRADE_COLUMNS
        else:
            rows = transfer.stored_candles(store, args.symbol, Timeframe(args.tf), start, end)
            columns = transfer.CANDLE_COLUMNS
        count = await transfer.write(rows, columns, sys.stdout, as_csv=args.format == "csv")
    log.info("%s: %d %s exported", args.symbol, count, args.what)


async def import_file(settings: Settings, args: argparse.Namespace) -> None:
    async with database(settings) as store:
        # Read in the event loop, which has nothing else to do here.
        with contextlib.nullcontext(sys.stdin) if args.file == "-" else _open(args.file) as file:
            if args.what == "trades":
                candles = transfer.candles_from_trades(transfer.read_trades(file, args.symbol))
            else:
                candles = transfer.read_candles(file, args.symbol)
            writer = MinuteWriter(store)
            try:
                stored, skipped = await transfer.load(writer, candles)
            except transfer.BadFileError as exc:
                raise SystemExit(
                    f"{args.file}: {exc}. What came before it may be stored."
                ) from None
    print(f"{stored} minutes stored" + (f", {skipped} too recent" if skipped else ""))


async def check_rollups(settings: Settings, args: argparse.Namespace) -> None:
    start, end = _range(args, 7 * DAY_MS)
    left = 0
    async with database(settings) as store:
        for symbol in [args.symbol] if args.symbol else settings.symbols:
            settled = await MinuteWriter(store).settled_before(symbol)
            async for found in verify.differences(store, symbol, start, min(end, settled)):
                for d in found:
                    print(f"{d.symbol} {d.tf} {from_ms(d.time).isoformat()}: {d.problem}")
                if args.fix and found:
                    await verify.fix(store, found)
                    print(f"{len(found)} rebuilt")
                else:
                    left += len(found)
    if left:
        raise SystemExit(1)


async def list_gaps(settings: Settings, args: argparse.Namespace) -> None:
    start, end = _range(args, DAY_MS)
    async with database(settings) as store:
        for symbol in [args.symbol] if args.symbol else settings.symbols:
            for gap in await find_gaps(store, symbol, start, end):
                print(
                    symbol,
                    from_ms(gap.start).isoformat(),
                    from_ms(gap.end).isoformat(),
                    gap.minutes,
                )


async def tail(settings: Settings, args: argparse.Namespace) -> None:
    try:
        names = expand_all(args.channels, frozenset(settings.symbols))
    except RefusedError as exc:
        raise SystemExit(f"{exc}: use candles:BTC-USDT:1m, trades:BTC-USDT or * for all") from None
    async with (
        aioredis.Redis.from_url(settings.redis_url, decode_responses=True) as redis,
        redis.pubsub(ignore_subscribe_messages=True) as pubsub,
    ):
        await pubsub.subscribe(*names)
        async for message in pubsub.listen():
            print(message["data"], flush=True)


async def webhook(settings: Settings, _: argparse.Namespace) -> None:
    url = settings.webhook_url.get_secret_value()
    if not url:
        raise SystemExit("set MDP_WEBHOOK_URL, and MDP_CANDLE_EVENTS=true for `mdp aggregate`")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # it logs every URL, token and all
    start_http_server(settings.metrics_port)
    async with (
        aioredis.Redis.from_url(settings.redis_url) as redis,
        httpx.AsyncClient(timeout=15) as http,
    ):
        await WebhookService(
            redis,
            http,
            url,
            secret=settings.webhook_secret.get_secret_value(),
            timeframes=settings.webhook_timeframes,
        ).run()


async def check(settings: Settings, args: argparse.Namespace) -> None:
    async with (
        database(settings) as store,
        aioredis.Redis.from_url(settings.redis_url) as redis,
    ):
        report = await status.collect(
            redis,
            store,
            settings.symbols,
            lookback_ms=settings.repair_lookback_minutes * 60_000,
            aliases=settings.symbol_aliases,
        )
    problems = status.problems(
        report,
        now_ms=now_ms(),
        max_age_ms=args.max_age,
        max_lag=args.max_lag,
        max_missing=args.max_missing,
    )
    print("\n".join(problems) or "ok")
    if problems:
        raise SystemExit(1)


def moment(value: str) -> int:
    """``parse_time`` for a command line."""
    try:
        return parse_time(value)
    except HTTPException as exc:
        raise argparse.ArgumentTypeError(exc.detail) from None


def _add_range(parser: argparse.ArgumentParser, default: str) -> None:
    parser.add_argument(
        "--from", dest="start", type=moment, help=f"epoch ms or ISO 8601; {default} before --to"
    )
    parser.add_argument(
        "--to", dest="end", type=moment, help="epoch ms or ISO 8601; by default now"
    )


def add_tools(commands: Any) -> None:
    export_cmd = commands.add_parser("export", help="write a range to standard output")
    export_cmd.set_defaults(run=export)
    export_cmd.add_argument("what", choices=["candles", "trades"])
    export_cmd.add_argument("symbol", type=str.upper)
    export_cmd.add_argument("--tf", choices=[tf.value for tf in Timeframe], default="1m")
    export_cmd.add_argument("--format", choices=["csv", "ndjson"], default="csv")
    _add_range(export_cmd, "a day")
    import_cmd = commands.add_parser("import", help="load a CSV or JSON lines file")
    import_cmd.set_defaults(run=import_file)
    import_cmd.add_argument("what", choices=["candles", "trades"], help="1m candles, or trades")
    import_cmd.add_argument("file", help="- for standard input")
    import_cmd.add_argument("--symbol", type=str.upper, help="if the file has no such column")
    verify_cmd = commands.add_parser("verify", help="compare higher timeframes with their minutes")
    verify_cmd.set_defaults(run=check_rollups)
    verify_cmd.add_argument("symbol", nargs="?", type=str.upper, help="by default all")
    verify_cmd.add_argument("--fix", action="store_true", help="rebuild those that differ")
    _add_range(verify_cmd, "a week")
    gaps_cmd = commands.add_parser("gaps", help="list the ranges of missing minutes")
    gaps_cmd.set_defaults(run=list_gaps)
    gaps_cmd.add_argument("symbol", nargs="?", type=str.upper, help="by default all")
    _add_range(gaps_cmd, "a day")
    tail_cmd = commands.add_parser("tail", help="print live frames, one a line")
    tail_cmd.set_defaults(run=tail)
    tail_cmd.add_argument("channels", nargs="+", metavar="CHANNEL", help="e.g. candles:*:1m")
    webhook_cmd = commands.add_parser("webhook", help="post closed candles to MDP_WEBHOOK_URL")
    webhook_cmd.set_defaults(run=webhook)
    check_cmd = commands.add_parser("check", help="exit 1 if a symbol is behind")
    check_cmd.set_defaults(run=check)
    check_cmd.add_argument("--max-age", type=parse_age, default="5m", help="of the watermark")
    check_cmd.add_argument("--max-lag", type=int, default=10_000, help="unread stream entries")
    check_cmd.add_argument("--max-missing", type=int, help="minutes in the repair lookback")
