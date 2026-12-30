"""`mdp migrate` over a database that 0.4.1 created and filled."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import psycopg
import pytest

from mdp.schema import Trade
from mdp.storage.timescale import TimescaleStore, migrate
from mdp.timeframes import Timeframe
from tests.conftest import DATABASE_URL, TIMESCALE_UP

pytestmark = pytest.mark.timescale

OLD_SCHEMA = Path(__file__).parent / "fixtures" / "schema_0.4.1.sql"
OLD_DATA = """
INSERT INTO trades
    SELECT now() - i * INTERVAL '1 hour', 'engine', i::text, 'BTC-USDT', 100 + i, 1, 'buy', now()
    FROM generate_series(1, 100) i;
SELECT compress_chunk(c) FROM show_chunks('trades', older_than => INTERVAL '1 day') c;
INSERT INTO candles
    (symbol, tf, bucket, open, high, low, close, volume, quote_volume, trades, closed)
    SELECT 'BTC-USDT', '1m', time_bucket('1 minute', now()) - i * INTERVAL '1 hour',
           1, 2, 0.5, 1.5, 3, 4.5, 7, true
    FROM generate_series(1, 600) i;
SELECT compress_chunk(c) FROM show_chunks('candles', older_than => INTERVAL '8 days') c;
INSERT INTO aggregator_state (symbol, state)
    VALUES ('BTC-USDT', '{"watermark": 1790244000000, "max_event": 1790244005000, "open": []}');
"""


@pytest.fixture
async def old_database() -> AsyncIterator[str]:
    if not TIMESCALE_UP:
        pytest.skip("TimescaleDB not reachable at DATABASE_URL")
    parts = urlsplit(DATABASE_URL)
    url = urlunsplit(parts._replace(path="/mdp_upgrade_test"))
    async with await psycopg.AsyncConnection.connect(DATABASE_URL, autocommit=True) as admin:
        await admin.execute("DROP DATABASE IF EXISTS mdp_upgrade_test WITH (FORCE)")
        await admin.execute("CREATE DATABASE mdp_upgrade_test")
        async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
            await conn.execute(OLD_SCHEMA.read_bytes())
            await conn.execute(OLD_DATA)
        try:
            yield url
        finally:
            await admin.execute("DROP DATABASE mdp_upgrade_test WITH (FORCE)")


async def test_an_existing_database_keeps_its_rows_and_its_dedup(old_database: str) -> None:
    before = await TimescaleStore.connect(old_database)
    trades = await before.recent_trades("BTC-USDT", 1_000)
    candles = await before.get_candles("BTC-USDT", Timeframe.M1, 0, 2**42, 5_000)
    await before.close()

    await migrate(old_database)
    await migrate(old_database)  # and again: every start runs it

    store = await TimescaleStore.connect(old_database)
    try:
        assert len(trades) == 100
        assert await store.recent_trades("BTC-USDT", 1_000) == trades
        assert await store.get_candles("BTC-USDT", Timeframe.M1, 0, 2**42, 5_000) == candles
        assert (await store.load_states(["BTC-USDT"]))["BTC-USDT"]["max_event"] == 1790244005000
        other = Trade.model_validate(trades[0].model_dump() | {"symbol": "ETH-USDT"})
        async with store.transaction() as tx:
            # Old rows, compressed chunks included, still deduplicate, and a trade that
            # shares its number and timestamp with another symbol's is new.
            assert await tx.insert_trades([*trades, other]) == [other]
            assert await tx.logged(trades) == {t.key for t in trades}
    finally:
        await store.close()
