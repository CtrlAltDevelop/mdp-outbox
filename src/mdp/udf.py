"""TradingView's Universal Data Feed, so its charting library can read this pipeline.

Point the library's ``UDFCompatibleDatafeed`` at ``http://host:8000/udf``. Prices
are JSON numbers here, because that protocol has no other form.
"""

from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Query, Request

from mdp.analytics import MAX_BUCKETS, resampled
from mdp.params import DAY_MS, ConditionalRoute, known_symbol, now_ms
from mdp.schema import Candle
from mdp.timeframes import BASE_TIMEFRAME, Timeframe

_RESOLUTIONS = {
    **{str(m): m * 60_000 for m in (1, 3, 5, 15, 30, 45, 60, 120, 240, 360, 720)},
    "1D": DAY_MS,
    "1W": 7 * DAY_MS,
}
_ALIASES = {"D": "1D", "W": "1W"}
_LATEST_S = 253_402_300_799  # the end of year 9999

router = APIRouter(prefix="/udf", route_class=ConditionalRoute, tags=["tradingview"])


@router.get("/config")
async def config() -> dict[str, Any]:
    return {
        "supported_resolutions": list(_RESOLUTIONS),
        "supports_search": True,
        "supports_group_request": False,
        "supports_marks": False,
        "supports_timescale_marks": False,
        "supports_time": True,
    }


@router.get("/time")
async def server_time() -> int:
    return now_ms() // 1_000


def _decimals(candle: Candle | None) -> int:
    if candle is None:
        return 2
    places = (
        -int(p.normalize().as_tuple().exponent)
        for p in (candle.open, candle.high, candle.low, candle.close)
    )
    return min(max(2, *places), 16)


@router.get("/symbols")
async def symbol_info(request: Request, symbol: str) -> dict[str, Any]:
    name = known_symbol(request, symbol.rpartition(":")[2])
    newest = await request.app.state.store.latest_candle(name, Timeframe.D1)
    return {
        "name": name,
        "ticker": name,
        "description": name.replace("-", " / "),
        "type": "crypto",
        "session": "24x7",
        "timezone": "Etc/UTC",
        "exchange": "",
        "listed_exchange": "",
        "minmov": 1,
        "pricescale": 10 ** _decimals(newest),
        "has_intraday": True,
        "has_daily": True,
        "has_weekly_and_monthly": True,
        "supported_resolutions": list(_RESOLUTIONS),
        "volume_precision": 8,
        "data_status": "streaming",
    }


@router.get("/search")
async def search(
    request: Request,
    query: Annotated[str, Query(max_length=64)] = "",
    limit: Annotated[int, Query(ge=1, le=100)] = 30,
) -> list[dict[str, str]]:
    names = [s for s in sorted(request.app.state.symbols) if query.upper() in s]
    return [
        {
            "symbol": name,
            "full_name": name,
            "description": name.replace("-", " / "),
            "exchange": "",
            "ticker": name,
            "type": "crypto",
        }
        for name in names[:limit]
    ]


@router.get("/history")
async def history(
    request: Request,
    *,
    symbol: str,
    resolution: str,
    end: Annotated[int, Query(alias="to", ge=1, le=_LATEST_S)],
    start: Annotated[int, Query(alias="from", ge=0, le=_LATEST_S)] = 0,
    countback: Annotated[int | None, Query(ge=1)] = None,
) -> dict[str, Any]:
    """Bars opening in ``[from, to)`` in seconds; ``countback`` replaces ``from``."""
    name = known_symbol(request, symbol.rpartition(":")[2])
    width = _RESOLUTIONS.get(_ALIASES.get(resolution, resolution))
    if width is None:
        raise HTTPException(422, f"unknown resolution {resolution!r}")
    store = request.app.state.store
    end_ms = min(end * 1_000, now_ms())
    # The library asks again for what is older than the first bar it got.
    wanted = min(countback or MAX_BUCKETS, MAX_BUCKETS) * width
    start_ms = end_ms - wanted if countback else max(start * 1_000, end_ms - wanted)
    start_ms = max(start_ms, 0)
    bars = await resampled(store, name, width, start_ms, end_ms) if start_ms < end_ms else []
    if not bars:
        older = await store.latest_candle(name, BASE_TIMEFRAME, before_ms=max(start_ms, 0))
        return {"s": "no_data"} | ({} if older is None else {"nextTime": older.time // 1_000})
    return {
        "s": "ok",
        "t": [b.time // 1_000 for b in bars],
        "o": [float(b.open) for b in bars],
        "h": [float(b.high) for b in bars],
        "l": [float(b.low) for b in bars],
        "c": [float(b.close) for b in bars],
        "v": [float(b.volume) for b in bars],
    }
