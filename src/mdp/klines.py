"""More venues' 1m history, and what makes any of them dependable."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from decimal import Decimal
from typing import Any

import httpx

from mdp.schema import Candle
from mdp.timeframes import BASE_TIMEFRAME

log = logging.getLogger(__name__)

_M1 = BASE_TIMEFRAME.ms


class OkxKlines:
    """``GET /api/v5/market/history-candles``: 300 minutes per request."""

    PAGE = 300
    PAUSE_S = 0.1  # the public limit is 20 requests in 2 seconds

    def __init__(
        self,
        http: httpx.AsyncClient,
        base_url: str = "https://www.okx.com",
        *,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._http = http
        self._base = base_url
        self._sleep = sleep

    @property
    def name(self) -> str:
        return "okx"

    async def klines(self, symbol: str, start_ms: int, end_ms: int) -> list[Candle]:
        out: list[Candle] = []
        for cursor in range(start_ms, end_ms, self.PAGE * _M1):
            stop = min(end_ms, cursor + self.PAGE * _M1)
            await self._sleep(self.PAUSE_S)
            response = await self._http.get(
                f"{self._base}/api/v5/market/history-candles",
                # Named after paging back in time, and both exclusive.
                params={
                    "instId": symbol,
                    "bar": "1m",
                    "after": stop,
                    "before": cursor - 1,
                    "limit": self.PAGE,
                },
            )
            response.raise_for_status()
            body = response.json()
            if body.get("code") != "0":
                raise RuntimeError(f"okx: {body.get('code')} {body.get('msg')}")
            out.extend(parse_okx_candles(symbol, body["data"], cursor, stop))
        return out


def parse_okx_candles(
    symbol: str, rows: list[list[str]], start_ms: int, end_ms: int
) -> list[Candle]:
    """``[start, open, high, low, close, base volume, _, quote volume, closed]``, newest first.

    OKX publishes no trade count (stored as 0) and no taker side.
    """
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
            trades=0,
            closed=True,
        )
        for row in reversed(rows)
        if start_ms <= int(row[0]) < end_ms and row[8] == "1"
    ]


class BitstampKlines:
    """``GET /api/v2/ohlc/{pair}/``: up to 1000 minutes per request."""

    PAGE = 1_000

    def __init__(self, http: httpx.AsyncClient, base_url: str = "https://www.bitstamp.net") -> None:
        self._http = http
        self._base = base_url

    @property
    def name(self) -> str:
        return "bitstamp"

    async def klines(self, symbol: str, start_ms: int, end_ms: int) -> list[Candle]:
        out: list[Candle] = []
        pair = symbol.replace("-", "").lower()
        for cursor in range(start_ms, end_ms, self.PAGE * _M1):
            stop = min(end_ms, cursor + self.PAGE * _M1)
            response = await self._http.get(
                f"{self._base}/api/v2/ohlc/{pair}/",
                params={
                    "step": 60,
                    "limit": self.PAGE,
                    "start": cursor // 1_000,
                    "end": (stop - _M1) // 1_000,
                },
            )
            response.raise_for_status()
            out.extend(parse_bitstamp_ohlc(symbol, response.json(), cursor, stop))
        return out


def parse_bitstamp_ohlc(
    symbol: str, body: Mapping[str, Any], start_ms: int, end_ms: int
) -> list[Candle]:
    """Like Coinbase: no trade count, no taker side, and a quote volume approximated by the
    typical price, ``(high + low + close) / 3``, times the volume.
    """
    candles: list[Candle] = []
    for row in body["data"]["ohlc"]:
        time_ms = int(row["timestamp"]) * 1_000
        if not start_ms <= time_ms < end_ms:
            continue
        high, low, close = (Decimal(row[k]) for k in ("high", "low", "close"))
        volume = Decimal(row["volume"])
        candles.append(
            Candle(
                symbol=symbol,
                tf=BASE_TIMEFRAME,
                time=time_ms,
                open=Decimal(row["open"]),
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


class AliasedKlines:
    """Asks a venue under its own symbol, and answers under ours."""

    def __init__(self, source: Any, aliases: Mapping[str, str]) -> None:
        self._source = source
        self._aliases = aliases
        self.PAGE = getattr(source, "PAGE", 1)

    @property
    def name(self) -> str:
        return str(self._source.name)

    async def klines(self, symbol: str, start_ms: int, end_ms: int) -> list[Candle]:
        candles: list[Candle] = await self._source.klines(
            self._aliases.get(symbol, symbol), start_ms, end_ms
        )
        return [c.model_copy(update={"symbol": symbol}) for c in candles]


_RETRIED = frozenset({429, 500, 502, 503, 504})


class RetryTransport(httpx.AsyncBaseTransport):
    """Sends a GET again after a rate limit, a server error or a lost connection.

    It waits as long as ``Retry-After`` says, or 1, 2, 4... seconds. A venue that asks
    for more than ``longest_wait_s`` gets its answer passed on: the next repair is
    soon enough.
    """

    def __init__(
        self,
        inner: httpx.AsyncBaseTransport | None = None,
        *,
        retries: int = 3,
        longest_wait_s: float = 60.0,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._inner = inner or httpx.AsyncHTTPTransport()
        self._retries = retries
        self._longest_wait = longest_wait_s
        self._sleep = sleep

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        for attempt in range(self._retries):
            wait = 2.0**attempt
            try:
                response = await self._inner.handle_async_request(request)
            except httpx.TransportError as exc:
                problem = repr(exc)
            else:
                if response.status_code not in _RETRIED:
                    return response
                wait = _retry_after(response) or wait
                if wait > self._longest_wait:
                    return response
                problem = f"HTTP {response.status_code}"
                await response.aclose()
            log.info("%s: %s, asking again in %.0fs", request.url.host, problem, wait)
            await self._sleep(wait)
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()


def _retry_after(response: httpx.Response) -> float:
    value = response.headers.get("retry-after", "")
    return float(value) if value.isascii() and value.isdigit() else 0
