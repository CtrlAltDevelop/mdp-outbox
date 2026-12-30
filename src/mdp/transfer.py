"""Candles and trades as files: ``mdp export`` and ``mdp import``.

CSV with a header, or one JSON object a line. An export can be imported again
as it is. Importing replaces the 1m candles it covers and rebuilds the higher
ones from them, so running it twice changes nothing.
"""

from __future__ import annotations

import csv
import json
import re
from collections.abc import AsyncIterator, Iterable, Iterator, Sequence
from decimal import Decimal, localcontext
from itertools import groupby
from typing import Any, TextIO

from pydantic import BaseModel, ValidationError

from mdp.aggregator import CandleBuilder, order_key
from mdp.backfill import SPAN_MS, MinuteWriter
from mdp.schema import EXACT, SYMBOL_PATTERN, Candle, Trade
from mdp.storage import CandleReader, TradeFilter
from mdp.timeframes import BASE_TIMEFRAME, Timeframe

_PAGE = 5_000
_SYMBOL = re.compile(SYMBOL_PATTERN)
CANDLE_COLUMNS = (
    *("symbol", "tf", "time", "open", "high", "low", "close", "volume", "quote_volume"),
    *("buy_volume", "trades", "closed"),
)
TRADE_COLUMNS = (
    *("source", "symbol", "trade_id", "price", "qty", "side", "ts_exchange", "ts_ingested"),
)


class BadFileError(ValueError):
    """The file cannot be read; the message says where and why."""


async def stored_candles(
    store: CandleReader, symbol: str, tf: Timeframe, start_ms: int, end_ms: int
) -> AsyncIterator[Sequence[Candle]]:
    """Closed candles in the range, a page at a time."""
    while page := await store.get_candles(symbol, tf, start_ms, end_ms, _PAGE, closed_only=True):
        yield page
        start_ms = page[-1].time + 1


async def stored_trades(
    store: CandleReader, symbol: str, start_ms: int, end_ms: int
) -> AsyncIterator[Sequence[Trade]]:
    where = TradeFilter(start_ms=start_ms, end_ms=end_ms)
    while page := await store.get_trades(symbol, where, _PAGE):
        yield page
        last = page[-1]
        after = (last.ts_exchange, last.trade_id, last.source)
        where = TradeFilter(start_ms=start_ms, end_ms=end_ms, after=after)


async def write(
    pages: AsyncIterator[Sequence[BaseModel]], columns: Sequence[str], out: TextIO, *, as_csv: bool
) -> int:
    count = 0
    writer = csv.DictWriter(out, columns, lineterminator="\n")
    if as_csv:
        writer.writeheader()
    async for page in pages:
        rows = [row.model_dump(mode="json", include=set(columns)) for row in page]
        if as_csv:
            writer.writerows(rows)
        else:
            out.writelines(json.dumps(row) + "\n" for row in rows)
        count += len(rows)
    return count


def _object(number: int, line: str) -> dict[str, Any]:
    try:
        record = json.loads(line, parse_float=Decimal)
    except (ValueError, RecursionError) as exc:
        raise BadFileError(f"line {number}: {exc!r}") from None
    if not isinstance(record, dict):
        raise BadFileError(f"line {number}: not an object")
    return record


def _records(file: TextIO) -> Iterator[tuple[int, dict[str, Any]]]:
    """Each record with its line number, whichever of the two formats it is."""
    first = file.readline()
    lines: Iterable[str] = (line for part in ([first], file) for line in part)
    if first.lstrip().startswith("{"):
        for number, line in enumerate(lines, 1):
            if line.strip():
                yield number, _object(number, line)
        return
    reader = csv.DictReader(lines)
    for row in reader:
        yield reader.line_num, {k: v for k, v in row.items() if k is not None and v != ""}


def _parse[M: BaseModel](number: int, record: dict[str, Any], kind: type[M]) -> M:
    try:
        return kind.model_validate(record)
    except ValidationError as exc:
        problems = (f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors()[:3])
        raise BadFileError(f"line {number}: {'; '.join(problems)}") from None


def read_candles(file: TextIO, symbol: str | None = None) -> Iterator[Candle]:
    """Closed 1m candles; ``symbol`` is for files without that column."""
    defaults = {"tf": BASE_TIMEFRAME.value, "closed": "true", "symbol": symbol}
    for number, record in _records(file):
        candle = _parse(number, defaults | record, Candle)
        _check(candle)
        if candle.closed:
            yield candle


def _check(c: Candle) -> None:
    where = f"{c.symbol} at {c.time}"
    if c.tf is not BASE_TIMEFRAME:
        raise BadFileError(f"{where}: import 1m candles; the higher ones are made from them")
    if c.time % BASE_TIMEFRAME.ms or c.time < 0:
        raise BadFileError(f"{where}: `time` is not the start of a minute in epoch ms")
    if not _SYMBOL.fullmatch(c.symbol):
        raise BadFileError(f"{where}: the symbol must be BASE-QUOTE, like BTC-USDT")
    if not 0 < c.low <= min(c.open, c.close) <= max(c.open, c.close) <= c.high:
        raise BadFileError(f"{where}: prices must be positive, with low and high around the others")
    if min(c.volume, c.quote_volume) < 0 or c.trades < 0:
        raise BadFileError(f"{where}: volumes and `trades` cannot be negative")
    if not 0 <= (c.buy_volume or 0) <= c.volume:
        raise BadFileError(f"{where}: `buy_volume` is a part of `volume`")


def read_trades(file: TextIO, symbol: str | None = None) -> Iterator[Trade]:
    for number, record in _records(file):
        defaults = {"source": "import", "symbol": symbol, "ts_ingested": record.get("ts_exchange")}
        yield _parse(number, defaults | record, Trade)


def candles_from_trades(trades: Iterable[Trade]) -> Iterator[Candle]:
    """1m candles, as the live path would have made them. The file is in minute order."""
    done: dict[str, int] = {}

    def minute_of(trade: Trade) -> tuple[str, int]:
        return trade.symbol, BASE_TIMEFRAME.floor(trade.ts_ms)

    for (symbol, minute), group in groupby(trades, minute_of):
        if minute <= done.get(symbol, -1):
            raise BadFileError(f"{symbol}: trades must be sorted by symbol, then time")
        done[symbol] = minute
        first, *rest = {t.key: t for t in group}.values()  # each trade once
        with localcontext(EXACT):
            builder = CandleBuilder.from_trade(
                first, BASE_TIMEFRAME, order_key(first), first.price * first.qty
            )
            for trade in rest:
                builder.add(trade, order_key(trade), trade.price * trade.qty)
        yield builder.snapshot(closed=True)


async def load(writer: MinuteWriter, candles: Iterable[Candle]) -> tuple[int, int]:
    """Store them a week at a time; return how many were stored, and how many were too new."""
    stored = skipped = 0
    for (symbol, _), group in groupby(candles, lambda c: (c.symbol, c.time // SPAN_MS)):
        batch = list({c.time: c for c in group}.values())  # the last one, if repeated
        written = await writer.store(symbol, batch)
        stored += written
        skipped += len(batch) - written
    return stored, skipped
