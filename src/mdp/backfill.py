"""History from exchange REST APIs: backfill, gap detection and repair.

The live path only ever sees what arrives on the WebSocket. When the feed drops
for ten minutes, those minutes have no candles: the aggregator never makes up a
candle it has no trades for, so a missing row always means *we did not see*,
never *nothing happened* — which is what makes gaps detectable at all.

Repair asks the exchange for its own 1m klines over exactly the missing minutes
and writes them as closed candles, then rebuilds the higher timeframes over the
same span from the 1m rows (see ADR 0004). Only buckets the aggregator's
watermark has already passed are touched; everything newer is still the live
path's to write.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Protocol

import httpx

from mdp.metrics import GAP_MINUTES, GAP_REPAIRED
from mdp.normalizer import BAD_PAYLOAD
from mdp.schema import Candle
from mdp.storage import Store
from mdp.timeframes import BASE_TIMEFRAME, TIMEFRAMES, Timeframe, from_ms

log = logging.getLogger(__name__)

M1 = BASE_TIMEFRAME.ms
# With no aggregator checkpoint to go by, treat minutes this old as settled.
SETTLE_MS = 2 * M1
# Written per transaction: aligned to 00:00 UTC so that no candle straddles two, and well
# under the 100,000 rows Timescale will decompress in one.
SPAN_MS = 7 * Timeframe.D1.ms
# A venue that is down, refuses, or answers with something else.
REPAIR_ERRORS = (httpx.HTTPError, RuntimeError, *BAD_PAYLOAD)


class KlineSource(Protocol):
    @property
    def name(self) -> str: ...

    async def klines(self, symbol: str, start_ms: int, end_ms: int) -> list[Candle]:
        """The venue's closed 1m candles with ``start_ms <= time < end_ms``."""
        ...


class BinanceKlines:
    """``GET /api/v3/klines``: up to 1000 minutes per request, paged forwards."""

    PAGE = 1_000

    def __init__(self, http: httpx.AsyncClient, base_url: str = "https://api.binance.com") -> None:
        self._http = http
        self._base = base_url

    @property
    def name(self) -> str:
        return "binance"

    async def klines(self, symbol: str, start_ms: int, end_ms: int) -> list[Candle]:
        out: list[Candle] = []
        cursor = start_ms
        while cursor < end_ms:
            response = await self._http.get(
                f"{self._base}/api/v3/klines",
                params={
                    "symbol": symbol.replace("-", ""),
                    "interval": "1m",
                    "startTime": cursor,
                    "endTime": end_ms - 1,
                    "limit": self.PAGE,
                },
            )
            response.raise_for_status()
            rows: list[list[Any]] = response.json()
            out.extend(parse_binance_klines(symbol, rows, end_ms))
            if len(rows) < self.PAGE:
                break
            cursor = int(rows[-1][0]) + M1
        return out


def parse_binance_klines(symbol: str, rows: list[list[Any]], end_ms: int) -> list[Candle]:
    # [open time, open, high, low, close, volume, close time, quote volume, trades,
    #  taker buy base volume, ...]
    return [
        Candle(
            symbol=symbol,
            tf=BASE_TIMEFRAME,
            time=int(row[0]),
            open=Decimal(row[1]),
            high=Decimal(row[2]),
            low=Decimal(row[3]),
            close=Decimal(row[4]),
            volume=Decimal(row[5]),
            quote_volume=Decimal(row[7]),
            buy_volume=Decimal(row[9]),
            trades=int(row[8]),
            closed=True,
        )
        for row in rows
        if int(row[0]) < end_ms
    ]


class KrakenKlines:
    """``GET /0/public/OHLC``. Kraken only serves the most recent 720 candles."""

    PAGE = 720

    def __init__(self, http: httpx.AsyncClient, base_url: str = "https://api.kraken.com") -> None:
        self._http = http
        self._base = base_url

    @property
    def name(self) -> str:
        return "kraken"

    async def klines(self, symbol: str, start_ms: int, end_ms: int) -> list[Candle]:
        response = await self._http.get(
            f"{self._base}/0/public/OHLC",
            params={"pair": symbol.replace("-", ""), "interval": 1, "since": start_ms // 1000 - 1},
        )
        response.raise_for_status()
        body = response.json()
        if body.get("error"):
            raise RuntimeError(f"kraken: {body['error']}")
        return parse_kraken_ohlc(symbol, body["result"], start_ms, end_ms)


def parse_kraken_ohlc(
    symbol: str, result: dict[str, Any], start_ms: int, end_ms: int
) -> list[Candle]:
    # Keyed by Kraken's own pair name (XXBTZUSD for BTCUSD), next to a "last" cursor.
    [rows] = [v for k, v in result.items() if k != "last"]
    candles: list[Candle] = []
    # [time (s), open, high, low, close, vwap, volume, count]
    for t, o, h, lo, c, vwap, volume, count in rows:
        time_ms = int(t) * 1000
        if start_ms <= time_ms < end_ms:
            candles.append(
                Candle(
                    symbol=symbol,
                    tf=BASE_TIMEFRAME,
                    time=time_ms,
                    open=Decimal(o),
                    high=Decimal(h),
                    low=Decimal(lo),
                    close=Decimal(c),
                    volume=Decimal(volume),
                    # Kraken publishes no quote volume; vwap * volume is its best reconstruction.
                    quote_volume=Decimal(vwap) * Decimal(volume),
                    trades=int(count),
                    closed=True,
                )
            )
    return candles


class CoinbaseKlines:
    """``GET /products/{id}/candles``, the public Exchange API: 300 minutes per request."""

    PAGE = 300
    PAUSE_S = 0.15  # the public limit is 10 requests a second

    def __init__(
        self,
        http: httpx.AsyncClient,
        base_url: str = "https://api.exchange.coinbase.com",
        *,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._http = http
        self._base = base_url
        self._sleep = sleep
        self._asked = False  # repair calls once per gap, so pace across calls too

    @property
    def name(self) -> str:
        return "coinbase"

    async def klines(self, symbol: str, start_ms: int, end_ms: int) -> list[Candle]:
        out: list[Candle] = []
        for cursor in range(start_ms, end_ms, self.PAGE * M1):
            if self._asked:
                await self._sleep(self.PAUSE_S)
            self._asked = True
            stop = min(end_ms, cursor + self.PAGE * M1)
            response = await self._http.get(
                f"{self._base}/products/{symbol}/candles",
                # Both bounds are inclusive.
                params={
                    "granularity": 60,
                    "start": from_ms(cursor).isoformat(),
                    "end": from_ms(stop - M1).isoformat(),
                },
            )
            response.raise_for_status()
            rows = response.json(parse_float=Decimal)
            out.extend(parse_coinbase_candles(symbol, rows, cursor, stop))
        return out


class BybitKlines:
    """``GET /v5/market/kline`` (spot): up to 1000 minutes per request."""

    PAGE = 1_000

    def __init__(self, http: httpx.AsyncClient, base_url: str = "https://api.bybit.com") -> None:
        self._http = http
        self._base = base_url

    @property
    def name(self) -> str:
        return "bybit"

    async def klines(self, symbol: str, start_ms: int, end_ms: int) -> list[Candle]:
        out: list[Candle] = []
        for cursor in range(start_ms, end_ms, self.PAGE * M1):
            stop = min(end_ms, cursor + self.PAGE * M1)
            response = await self._http.get(
                f"{self._base}/v5/market/kline",
                params={
                    "category": "spot",
                    "symbol": symbol.replace("-", ""),
                    "interval": "1",
                    "start": cursor,
                    "end": stop - 1,
                    "limit": self.PAGE,
                },
            )
            response.raise_for_status()
            body = response.json()
            if body.get("retCode") != 0:
                raise RuntimeError(f"bybit: {body.get('retCode')} {body.get('retMsg')}")
            out.extend(parse_bybit_klines(symbol, body["result"]["list"], cursor, stop))
        return out


def parse_bybit_klines(
    symbol: str, rows: list[list[str]], start_ms: int, end_ms: int
) -> list[Candle]:
    """``[start, open, high, low, close, volume, turnover]``, newest first on the wire.

    Bybit publishes no trade count (stored as 0) and no taker side.
    """
    return [
        Candle(
            symbol=symbol,
            tf=BASE_TIMEFRAME,
            time=int(t),
            open=Decimal(o),
            high=Decimal(h),
            low=Decimal(lo),
            close=Decimal(c),
            volume=Decimal(volume),
            quote_volume=Decimal(turnover),
            trades=0,
            closed=True,
        )
        for t, o, h, lo, c, volume, turnover in sorted(rows, key=lambda row: int(row[0]))
        if start_ms <= int(t) < end_ms
    ]


def parse_coinbase_candles(
    symbol: str, rows: list[list[Any]], start_ms: int, end_ms: int
) -> list[Candle]:
    """``[time (s), low, high, open, close, volume]``, newest first on the wire.

    Coinbase publishes neither a trade count (stored as 0) nor a quote volume,
    which is approximated by the typical price, ``(high + low + close) / 3``,
    times the volume. The taker's side is unknown.
    """
    candles: list[Candle] = []
    for t, *values in sorted(rows):
        time_ms = int(t) * 1000
        if not start_ms <= time_ms < end_ms:  # the API may return more than asked
            continue
        low, high, open_, close, volume = (Decimal(str(v)) for v in values)
        candles.append(
            Candle(
                symbol=symbol,
                tf=BASE_TIMEFRAME,
                time=time_ms,
                open=open_,
                high=high,
                low=low,
                close=close,
                volume=volume,
                quote_volume=((high + low + close) / 3 * volume).quantize(Decimal("1e-8")),
                trades=0,
                closed=True,
            )
        )
    return candles


def contiguous(minutes: Sequence[int]) -> list[tuple[int, int]]:
    """Group sorted minute starts into half-open ``[start, end)`` runs."""
    runs: list[tuple[int, int]] = []
    for minute in minutes:
        if runs and runs[-1][1] == minute:
            runs[-1] = (runs[-1][0], minute + M1)
        else:
            runs.append((minute, minute + M1))
    return runs


def requests_for(missing: Sequence[int], page: int) -> list[tuple[int, int]]:
    """Ranges that cover the missing minutes, joining runs that fit one ``page`` of minutes."""
    ranges: list[tuple[int, int]] = []
    for start, end in contiguous(missing):
        if ranges and end - ranges[-1][0] <= page * M1:
            ranges[-1] = (ranges[-1][0], end)
        else:
            ranges.append((start, end))
    return ranges


def _spans(start_ms: int, end_ms: int) -> Iterator[tuple[int, int]]:
    while start_ms < end_ms:
        stop = min(end_ms, start_ms - start_ms % SPAN_MS + SPAN_MS)
        yield start_ms, stop
        start_ms = stop


@dataclass(frozen=True, slots=True)
class RepairReport:
    symbol: str
    missing: int
    repaired: int


def _wall_clock_ms() -> int:
    return time.time_ns() // 1_000_000


class MinuteWriter:
    """Puts 1m candles that did not come down the stream into the store."""

    def __init__(self, store: Store, *, clock_ms: Callable[[], int] = _wall_clock_ms) -> None:
        self._store = store
        self._clock_ms = clock_ms

    async def settled_before(self, symbol: str) -> int:
        """Minutes before this are closed: the aggregator's watermark, or a margin behind now."""
        return self._settled(await self._store.load_states([symbol]), symbol)

    def _settled(self, states: Mapping[str, Mapping[str, Any]], symbol: str) -> int:
        state = states.get(symbol)
        limit: int = state["watermark"] if state else self._clock_ms() - SETTLE_MS
        return BASE_TIMEFRAME.floor(limit)

    async def store(self, symbol: str, candles: Sequence[Candle]) -> int:
        """Write closed 1m candles from elsewhere; those not settled yet are left out."""
        settled = await self.settled_before(symbol)
        kept = [c for c in candles if c.time < settled]
        if kept:
            times = [c.time for c in kept]
            await self._write(symbol, kept, min(times), max(times) + M1, settled)
        return len(kept)

    async def _write(
        self, symbol: str, candles: list[Candle], start_ms: int, end_ms: int, settled: int
    ) -> None:
        """Store the minutes and the higher candles they change, together.

        A crash between the two would leave those candles wrong for good: their
        minutes would no longer be missing, so no repair would look there again.
        """
        for span_start, span_end in _spans(start_ms, end_ms):
            async with self._store.transaction() as tx:
                await tx.lock_symbols([symbol])  # not while the aggregator closes a bucket
                await tx.upsert_candles([c for c in candles if span_start <= c.time < span_end])
                # Read again: the watermark may have closed a bucket while we were fetching.
                now_settled = max(settled, self._settled(await tx.load_states([symbol]), symbol))
                for tf in TIMEFRAMES[1:]:
                    covering = tf.floor(span_end + tf.ms - 1)  # the last bucket it reaches
                    await tx.rollup(symbol, tf, span_start, min(covering, now_settled))


class Backfiller(MinuteWriter):
    def __init__(
        self,
        store: Store,
        source: KlineSource,
        *,
        clock_ms: Callable[[], int] = _wall_clock_ms,
    ) -> None:
        super().__init__(store, clock_ms=clock_ms)
        self._source = source

    async def backfill(self, symbol: str, start_ms: int, end_ms: int) -> int:
        """Load the venue's 1m history for a range, overwriting what is there."""
        settled = await self.settled_before(symbol)
        start, end = BASE_TIMEFRAME.floor(start_ms), min(BASE_TIMEFRAME.floor(end_ms), settled)
        if start >= end:
            return 0
        written = 0
        for span_start, span_end in _spans(start, end):
            candles = await self._source.klines(symbol, span_start, span_end)
            await self._write(symbol, candles, span_start, span_end, settled)
            written += len(candles)
            log.info(
                "backfilled %s up to %s from %s",
                symbol,
                from_ms(span_end).isoformat(),
                self._source.name,
            )
        return written

    async def repair(self, symbol: str, lookback_ms: int) -> RepairReport:
        """Find minutes with no candle inside the lookback window and fetch just those."""
        settled = await self.settled_before(symbol)
        missing = await self._store.missing_minutes(symbol, settled - lookback_ms, settled)
        GAP_MINUTES.labels(symbol).set(len(missing))
        if not missing:
            return RepairReport(symbol, 0, 0)
        wanted = set(missing)
        fetched: list[Candle] = []
        failure: Exception | None = None
        for start, end in requests_for(missing, getattr(self._source, "PAGE", 1)):
            try:
                candles = await self._source.klines(symbol, start, end)
            except Exception as exc:  # raised again below, once what did arrive is stored
                failure = exc
                break
            fetched.extend(c for c in candles if c.time in wanted)
        await self._write(symbol, fetched, missing[0], missing[-1] + M1, settled)
        GAP_REPAIRED.labels(symbol).inc(len(fetched))
        log.info(
            "%s: %d minutes missing since %s, %d recovered from %s",
            symbol,
            len(missing),
            from_ms(missing[0]).isoformat(),
            len(fetched),
            self._source.name,
        )
        if failure is not None:
            raise failure
        return RepairReport(symbol, len(missing), len(fetched))


async def repair_forever(
    backfiller: Backfiller,
    symbols: Sequence[str],
    *,
    lookback_ms: int,
    interval_s: float,
) -> None:
    while True:
        for symbol in symbols:
            try:
                await backfiller.repair(symbol, lookback_ms)
            # One venue's outage or error page must not stop the other symbols.
            except REPAIR_ERRORS as exc:
                log.warning("repairing %s failed, will retry: %r", symbol, exc)
        await asyncio.sleep(interval_s)
