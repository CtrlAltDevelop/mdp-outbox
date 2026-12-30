"""``mdp``: one entry point, one subcommand per process.

    mdp migrate                      create or update the database schema
    mdp ingest                       run the configured source into Redis
    mdp aggregate                    build candles from the trade streams
    mdp api                          serve REST, WebSocket and /metrics
    mdp repair [--once]              find missing minutes and fetch them
    mdp backfill SYMBOL FROM TO      load exchange history for a range
    mdp export candles|trades ...    write a range as CSV or JSON lines
    mdp import candles|trades FILE   load a file, rebuilding higher timeframes
    mdp verify [--fix]               compare higher timeframes with their 1m candles
    mdp gaps                         list the ranges of missing minutes
    mdp tail CHANNEL...              print live candles or trades
    mdp webhook                      post closed candles to MDP_WEBHOOK_URL
    mdp dlq list|replay|purge        inspect, replay or delete dead-lettered messages
    mdp status [--json]              watermark, lag, gaps and dead letters per symbol
    mdp check                        exit 1 if a symbol is behind, for cron and probes

Every process reads the same ``MDP_*`` settings (see ``mdp.config``), so the
docker-compose file runs one image with a different command per service.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import signal
import sys
import time
from collections.abc import AsyncIterator, Callable, Coroutine, Sequence
from contextlib import asynccontextmanager
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import httpx
import redis.asyncio as aioredis
import uvicorn
from prometheus_client import start_http_server

from mdp import dlq, status
from mdp.aggregation import AggregationService
from mdp.api import create_app
from mdp.backfill import (
    REPAIR_ERRORS,
    Backfiller,
    BinanceKlines,
    BybitKlines,
    CoinbaseKlines,
    KlineSource,
    KrakenKlines,
    repair_forever,
)
from mdp.config import Settings
from mdp.ingest import IngestService
from mdp.klines import AliasedKlines, BitstampKlines, OkxKlines, RetryTransport
from mdp.logs import JsonFormatter
from mdp.normalizer import Normalizer, RejectReason
from mdp.params import Backend
from mdp.sources import TradeSource, binance, bitstamp, bybit, coinbase, kraken, okx
from mdp.sources.binance import BinanceSource
from mdp.sources.bitstamp import BitstampSource
from mdp.sources.bybit import BybitSource
from mdp.sources.coinbase import CoinbaseSource
from mdp.sources.engine import EngineFormat, EngineSource
from mdp.sources.kraken import KrakenSource
from mdp.sources.okx import OkxSource
from mdp.sources.synthetic import SyntheticSource
from mdp.storage.timescale import TimescaleStore, migrate
from mdp.tools import Tool, add_tools, moment, parse_age

log = logging.getLogger("mdp")


def engine_format(settings: Settings) -> EngineFormat:
    return EngineFormat(
        price_scale=settings.engine_price_scale,
        qty_scale=settings.engine_qty_scale,
        ts_unit=settings.engine_ts_unit,
        **settings.engine_fields,
    )


def normalizer(settings: Settings) -> Normalizer:
    return Normalizer(
        settings.symbols,
        aliases=settings.symbol_aliases,
        max_price_jump_pct=settings.max_price_jump_pct,
    )


def build_source(settings: Settings) -> TradeSource:  # noqa: PLR0911 - one return per source
    symbols = [settings.venue_symbol(s) for s in settings.symbols]
    url = settings.source_url
    match settings.source:
        case "synthetic":
            return SyntheticSource(
                symbols, seed=settings.synthetic_seed, rate=settings.synthetic_rate
            )
        case "binance":
            return BinanceSource(symbols, base_url=url or binance.WS_URL)
        case "kraken":
            return KrakenSource(symbols, url=url or kraken.WS_URL)
        case "coinbase":
            return CoinbaseSource(symbols, url=url or coinbase.WS_URL)
        case "bybit":
            return BybitSource(symbols, url=url or bybit.WS_URL)
        case "okx":
            return OkxSource(symbols, url=url or okx.WS_URL)
        case "bitstamp":
            return BitstampSource(symbols, url=url or bitstamp.WS_URL)
        case "engine":
            fmt = engine_format(settings)
            engine = urlsplit(settings.engine_url)
            if engine.scheme in ("ws", "wss"):
                return EngineSource.over_websocket(settings.engine_url, symbols, fmt=fmt)
            if engine.scheme in ("redis", "rediss") and engine.fragment:
                engine_redis = aioredis.Redis.from_url(urlunsplit(engine._replace(fragment="")))
                return EngineSource.over_redis(engine_redis, engine.fragment, symbols, fmt=fmt)
            raise SystemExit("MDP_ENGINE_URL must be ws(s)://... or redis://host/db#stream-key")


async def ingest(settings: Settings) -> None:
    start_http_server(settings.metrics_port)
    source = build_source(settings)
    log.info("ingesting %s from %s", ",".join(settings.symbols), source.name)
    async with aioredis.Redis.from_url(settings.redis_url) as redis:
        service = IngestService(source, normalizer(settings), redis)
        _on_terminate(service.stop)  # what was read is still written
        await service.run()


async def aggregate(settings: Settings) -> None:
    start_http_server(settings.metrics_port)
    async with aioredis.Redis.from_url(settings.redis_url) as redis:
        store = await TimescaleStore.connect(settings.database_url)
        service = AggregationService(
            redis,
            store,
            settings.symbols,
            consumer=settings.consumer,
            allowed_lateness_ms=settings.allowed_lateness_ms,
            idle_grace_ms=settings.idle_grace_ms,
            batch_size=settings.batch_size,
            candle_events=settings.candle_events,
        )
        log.info("aggregating %s as %s", ",".join(settings.symbols), settings.consumer)
        try:
            await service.run()
        finally:
            await store.close()


async def show_status(settings: Settings, *, as_json: bool) -> None:
    store = await TimescaleStore.connect(settings.database_url)
    try:
        async with aioredis.Redis.from_url(settings.redis_url) as redis:
            report = await status.collect(
                redis,
                store,
                settings.symbols,
                lookback_ms=settings.repair_lookback_minutes * 60_000,
                aliases=settings.symbol_aliases,
            )
    finally:
        await store.close()
    if as_json:
        print(status.to_json(report))
    else:
        print(status.render(report, now_ms=time.time_ns() // 1_000_000))


def uvicorn_log_level(settings: Settings) -> str:
    """Below ``info`` uvicorn logs headers and frames, which carry the API key."""
    level = settings.log_level.lower()
    keyed = settings.api_key.get_secret_value() or settings.api_keys
    if keyed and level in ("debug", "trace"):
        return "info"
    return level


async def api(settings: Settings) -> None:
    @asynccontextmanager
    async def resources() -> AsyncIterator[tuple[Backend, aioredis.Redis]]:
        store = await TimescaleStore.connect(settings.database_url)
        redis = aioredis.Redis.from_url(settings.redis_url)
        try:
            yield store, redis
        finally:
            await redis.aclose()
            await store.close()

    app = create_app(
        resources,
        settings.symbols,
        api_key=settings.api_key.get_secret_value(),
        api_keys={name: key.get_secret_value() for name, key in settings.api_keys.items()},
        cors_origins=settings.cors_origins,
        rate_limit=settings.rate_limit,
        gzip=settings.gzip,
        ws_origins=settings.ws_origins,
        ws_max_clients=settings.ws_max_clients,
        ws_max_channels=settings.ws_max_channels,
        ws_queue_size=settings.ws_queue_size,
    )
    # As JSON, its lines go through our handler: no logging setup of its own.
    log_config = None if settings.log_format == "json" else uvicorn.config.LOGGING_CONFIG
    config = uvicorn.Config(
        app,
        host=settings.api_host,
        port=settings.api_port,
        log_level=uvicorn_log_level(settings),
        log_config=log_config,
        timeout_graceful_shutdown=5,  # an event stream never ends by itself
    )
    await uvicorn.Server(config).serve()


_KLINES: dict[str, Callable[..., KlineSource]] = {
    "binance": BinanceKlines,
    "kraken": KrakenKlines,
    "coinbase": CoinbaseKlines,
    "bybit": BybitKlines,
    "okx": OkxKlines,
    "bitstamp": BitstampKlines,
}


def kline_source(settings: Settings, http: httpx.AsyncClient) -> KlineSource:
    make = _KLINES[settings.repair_source]
    source = make(http, settings.repair_url.rstrip("/")) if settings.repair_url else make(http)
    return AliasedKlines(source, settings.symbol_aliases) if settings.symbol_aliases else source


def venue_http(settings: Settings) -> httpx.AsyncClient:
    transport = RetryTransport(retries=settings.repair_retries)
    return httpx.AsyncClient(timeout=15, transport=transport)


async def repair(settings: Settings, *, once: bool) -> None:
    store = await TimescaleStore.connect(settings.database_url)
    try:
        async with venue_http(settings) as http:
            backfiller = Backfiller(store, kline_source(settings, http))
            lookback_ms = settings.repair_lookback_minutes * 60_000
            if once:
                failed = False
                for symbol in settings.symbols:
                    try:
                        report = await backfiller.repair(symbol, lookback_ms)
                    except REPAIR_ERRORS as exc:
                        failed = True
                        print(f"{symbol}: failed, {exc!r}", file=sys.stderr)
                    else:
                        print(f"{symbol}: {report.missing} missing, {report.repaired} repaired")
                if failed:
                    raise SystemExit(1)
                return
            start_http_server(settings.metrics_port)
            await repair_forever(
                backfiller,
                settings.symbols,
                lookback_ms=lookback_ms,
                interval_s=settings.repair_interval_s,
            )
    finally:
        await store.close()


async def backfill(settings: Settings, symbol: str, start: str, end: str) -> None:
    try:
        start_ms, end_ms = moment(start), moment(end)
    except argparse.ArgumentTypeError as exc:
        raise SystemExit(str(exc)) from None
    store = await TimescaleStore.connect(settings.database_url)
    try:
        async with venue_http(settings) as http:
            backfiller = Backfiller(store, kline_source(settings, http))
            written = await backfiller.backfill(symbol, start_ms, end_ms)
            print(f"{symbol}: {written} minutes written")
    finally:
        await store.close()


async def dead_letters(settings: Settings, args: argparse.Namespace) -> None:
    reason = RejectReason(args.reason) if args.reason else None
    async with aioredis.Redis.from_url(settings.redis_url) as redis:
        if args.action == "list":
            for e in await dlq.entries(redis, limit=args.limit, reason=reason):
                print(f"{e.id}  {e.at}  {e.stage}  {e.reason}  {e.source}  {e.detail}")
                print(f"    {e.payload[:200]!r}")
            return
        if args.action == "purge":
            removed = await dlq.purge(redis, reason=reason, older_than_ms=args.older_than)
            print(f"{removed} purged")
            return
        fmt = engine_format(settings)
        report = await dlq.replay(
            redis, settings.symbols, fmt, reason=reason, aliases=settings.symbol_aliases
        )
    print(f"{report.replayed} replayed, {report.kept} still refused, {report.late} late skipped")


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="mdp", description="Market Data Pipeline")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("migrate", help="create or update the database schema")
    commands.add_parser("ingest", help="run the configured source into Redis")
    commands.add_parser("aggregate", help="build candles from the trade streams")
    commands.add_parser("api", help="serve REST, WebSocket and /metrics")
    repair_cmd = commands.add_parser("repair", help="find missing minutes and fetch them")
    repair_cmd.add_argument("--once", action="store_true", help="one pass, then exit")
    backfill_cmd = commands.add_parser("backfill", help="load exchange history for a range")
    backfill_cmd.add_argument("symbol", help="canonical symbol, e.g. BTC-USDT")
    backfill_cmd.add_argument("start", help="epoch ms or ISO 8601")
    backfill_cmd.add_argument("end", help="epoch ms or ISO 8601")
    dlq_cmd = commands.add_parser("dlq", help="inspect or replay dead-lettered messages")
    actions = dlq_cmd.add_subparsers(dest="action", required=True)
    list_cmd = actions.add_parser("list", help="newest entries first")
    list_cmd.add_argument("--reason", choices=[r.value for r in RejectReason])
    list_cmd.add_argument("--limit", type=int, default=20)
    replay_cmd = actions.add_parser("replay", help="resend what is accepted now; never `late`")
    replay_cmd.add_argument(
        "--reason", choices=[r.value for r in RejectReason if r is not RejectReason.LATE]
    )
    purge_cmd = actions.add_parser("purge", help="delete entries by reason, age or both")
    purge_cmd.add_argument("--reason", choices=[r.value for r in RejectReason])
    purge_cmd.add_argument("--older-than", type=parse_age, metavar="AGE", help="e.g. 12h or 7d")
    status_cmd = commands.add_parser(
        "status", help="watermark, lag, gaps and dead letters per symbol"
    )
    status_cmd.add_argument("--json", action="store_true", help="machine-readable output")
    add_tools(commands)
    args = parser.parse_args(argv)
    if args.command == "dlq" and args.action == "purge" and not (args.reason or args.older_than):
        purge_cmd.error("give --reason, --older-than or both")
    return args


def command(  # noqa: PLR0911 - one return per subcommand
    args: argparse.Namespace, settings: Settings
) -> Coroutine[Any, Any, None]:
    match args.command:
        case "migrate":
            return migrate(
                settings.database_url,
                trade_days=settings.trade_retention_days,
                candle_days=settings.candle_retention_days,
            )
        case "ingest":
            return ingest(settings)
        case "aggregate":
            return aggregate(settings)
        case "api":
            return api(settings)
        case "repair":
            return repair(settings, once=args.once)
        case "status":
            return show_status(settings, as_json=args.json)
        case "dlq":
            return dead_letters(settings, args)
        case "backfill":
            return backfill(settings, args.symbol.upper(), args.start, args.end)
        case _:
            run: Tool = args.run
            return run(settings, args)


def _on_terminate(stop: Callable[[], object]) -> None:
    with contextlib.suppress(NotImplementedError):  # Windows has no such signal
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop)


async def run_until_terminated(work: Coroutine[Any, Any, None], *, handled: bool = False) -> None:
    """Run a command; SIGTERM ends it in order, closing its connections.

    As a container's first process, one without a handler would ignore the signal
    and be killed when the grace period runs out. Uvicorn has its own (``handled``).
    """
    if handled:
        await work
        return
    task = asyncio.ensure_future(work)
    _on_terminate(task.cancel)
    try:
        await asyncio.wait([task])
    except asyncio.CancelledError:  # Ctrl-C
        task.cancel()
        await asyncio.wait([task])
        raise
    if task.cancelled():
        log.info("terminated")
        return
    task.result()


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    settings = Settings()
    logging.basicConfig(
        level=settings.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    if settings.log_format == "json":
        for handler in logging.getLogger().handlers:
            handler.setFormatter(JsonFormatter())
    # psycopg's async driver needs a selector loop; it is the default outside Windows.
    loop_factory = asyncio.SelectorEventLoop if sys.platform == "win32" else None
    with contextlib.suppress(KeyboardInterrupt):
        work = run_until_terminated(command(args, settings), handled=args.command == "api")
        asyncio.run(work, loop_factory=loop_factory)


if __name__ == "__main__":
    main()
