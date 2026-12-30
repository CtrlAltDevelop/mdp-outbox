-- Market Data Pipeline schema. Idempotent: `mdp migrate` runs it on every start.

-- Replicas starting together take turns: the script is one transaction.
SELECT pg_advisory_xact_lock(hashtextextended('mdp migrate', 0));

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- The trade log. Its unique index, `trades_identity`, is the durable dedup: a
-- redelivered trade conflicts and is skipped. Timescale requires the
-- partitioning column in every unique index; a trade's timestamp never changes,
-- so adding `ts` to the key does not weaken it.
CREATE TABLE IF NOT EXISTS trades (
    ts          timestamptz NOT NULL,
    source      text        NOT NULL,
    trade_id    text        NOT NULL,
    symbol      text        NOT NULL,
    price       numeric     NOT NULL,
    qty         numeric     NOT NULL,
    side        text        NOT NULL,
    ts_ingested timestamptz NOT NULL
);
SELECT create_hypertable('trades', by_range('ts', INTERVAL '1 day'), if_not_exists => TRUE);
-- Up to 0.4.1 a primary key without the symbol did this job, and lost one of two
-- symbols' trades that shared a number and a timestamp. The index is built first,
-- while reads go on; dropping the key then takes only a moment.
CREATE UNIQUE INDEX IF NOT EXISTS trades_identity ON trades (source, symbol, trade_id, ts);
ALTER TABLE trades DROP CONSTRAINT IF EXISTS trades_pkey;
-- For `GET /v1/trades`: a symbol's newest trades.
CREATE INDEX IF NOT EXISTS trades_symbol_ts ON trades (symbol, ts DESC);

-- One row per (symbol, timeframe, bucket). Rows are whole snapshots, so an
-- upsert that replays an old write leaves the row exactly as it was.
CREATE TABLE IF NOT EXISTS candles (
    symbol       text        NOT NULL,
    tf           text        NOT NULL,
    bucket       timestamptz NOT NULL,
    open         numeric     NOT NULL,
    high         numeric     NOT NULL,
    low          numeric     NOT NULL,
    close        numeric     NOT NULL,
    volume       numeric     NOT NULL,
    quote_volume numeric     NOT NULL,
    trades       bigint      NOT NULL,
    closed       boolean     NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, tf, bucket)
);
SELECT create_hypertable('candles', by_range('bucket', INTERVAL '7 days'), if_not_exists => TRUE);
-- The taker-buy part of `volume`; NULL where it is unknown (rows written before
-- this column existed, and history from venues that do not report sides).
ALTER TABLE candles ADD COLUMN IF NOT EXISTS buy_volume numeric;

-- The aggregator's checkpoint: watermark and open buckets per symbol, written
-- in the same transaction as the candles it produced.
CREATE TABLE IF NOT EXISTS aggregator_state (
    symbol     text        PRIMARY KEY,
    state      jsonb       NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- Closed candles on their way to the `mdp:candles` stream (`MDP_CANDLE_EVENTS`): written
-- with the candle, deleted once they are in the stream.
CREATE TABLE IF NOT EXISTS candle_events (
    id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    symbol  text   NOT NULL,
    payload text   NOT NULL
);

-- One-off data migrations that have already run.
CREATE TABLE IF NOT EXISTS schema_migrations (
    name       text        PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

-- 15m and 4h were added after 1m history existed: roll it up, once. Buckets the
-- aggregator's watermark has not passed are left to the live path, which seeds
-- them from the same 1m rows. A bucket where history begins is kept although
-- partial, as it is in every other timeframe.
DO $$
BEGIN
    INSERT INTO schema_migrations (name) VALUES ('rollup-15m-4h') ON CONFLICT DO NOTHING;
    IF FOUND THEN
        INSERT INTO candles
            (symbol, tf, bucket, open, high, low, close, volume, quote_volume, buy_volume,
             trades, closed)
        SELECT c.symbol, w.tf, time_bucket(w.width, c.bucket),
               first(c.open, c.bucket), max(c.high), min(c.low), last(c.close, c.bucket),
               sum(c.volume), sum(c.quote_volume),
               CASE WHEN count(c.buy_volume) = count(*) THEN sum(c.buy_volume) END,
               sum(c.trades), true
        FROM candles c
        CROSS JOIN (VALUES ('15m', INTERVAL '15 minutes'), ('4h', INTERVAL '4 hours'))
            AS w(tf, width)
        LEFT JOIN aggregator_state s ON s.symbol = c.symbol
        WHERE c.tf = '1m'
        GROUP BY c.symbol, w.tf, w.width, time_bucket(w.width, c.bucket), s.state
        HAVING time_bucket(w.width, min(c.bucket)) + w.width <= coalesce(
            to_timestamp((s.state ->> 'watermark')::bigint / 1000.0),
            now() - INTERVAL '2 minutes'
        )
        ON CONFLICT DO NOTHING;
    END IF;
END
$$;

-- 30m and 2h came later still: the same one-off roll-up. Buckets the
-- aggregator's watermark has not passed are left to the live path, which seeds
-- them from the same 1m rows. A bucket where history begins is kept although
-- partial, as it is in every other timeframe.
DO $$
BEGIN
    INSERT INTO schema_migrations (name) VALUES ('rollup-30m-2h') ON CONFLICT DO NOTHING;
    IF FOUND THEN
        INSERT INTO candles
            (symbol, tf, bucket, open, high, low, close, volume, quote_volume, buy_volume,
             trades, closed)
        SELECT c.symbol, w.tf, time_bucket(w.width, c.bucket),
               first(c.open, c.bucket), max(c.high), min(c.low), last(c.close, c.bucket),
               sum(c.volume), sum(c.quote_volume),
               CASE WHEN count(c.buy_volume) = count(*) THEN sum(c.buy_volume) END,
               sum(c.trades), true
        FROM candles c
        CROSS JOIN (VALUES ('30m', INTERVAL '30 minutes'), ('2h', INTERVAL '2 hours'))
            AS w(tf, width)
        LEFT JOIN aggregator_state s ON s.symbol = c.symbol
        WHERE c.tf = '1m'
        GROUP BY c.symbol, w.tf, w.width, time_bucket(w.width, c.bucket), s.state
        HAVING time_bucket(w.width, min(c.bucket)) + w.width <= coalesce(
            to_timestamp((s.state ->> 'watermark')::bigint / 1000.0),
            now() - INTERVAL '2 minutes'
        )
        ON CONFLICT DO NOTHING;
    END IF;
END
$$;

-- Compression. Changing these settings once chunks are compressed is an
-- error, so they are applied only the first time.
DO $$
BEGIN
    IF NOT (SELECT compression_enabled FROM timescaledb_information.hypertables
            WHERE hypertable_name = 'trades') THEN
        ALTER TABLE trades SET (
            timescaledb.compress,
            timescaledb.compress_segmentby = 'symbol',
            timescaledb.compress_orderby = 'ts DESC'
        );
    END IF;
    IF NOT (SELECT compression_enabled FROM timescaledb_information.hypertables
            WHERE hypertable_name = 'candles') THEN
        ALTER TABLE candles SET (
            timescaledb.compress,
            timescaledb.compress_segmentby = 'symbol, tf',
            timescaledb.compress_orderby = 'bucket DESC'
        );
    END IF;
END
$$;

-- The trade log only has to outlive the lateness window and a restart; a week
-- is generous. Candles are the product and are kept, compressed after a week.
SELECT add_compression_policy('trades', INTERVAL '1 day', if_not_exists => TRUE);
SELECT add_retention_policy('trades', INTERVAL '7 days', if_not_exists => TRUE);
SELECT add_compression_policy('candles', INTERVAL '7 days', if_not_exists => TRUE);
