# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
For this project, "breaking" means a change to the candle payload, the
WebSocket protocol, the REST parameters or an `MDP_*` setting.

## [Unreleased]

## [0.5.0] - 2026-12-30

**Upgrading.** Stop `ingest` and `aggregate`, run `mdp migrate`, then start 0.5.0.
The migration builds a new unique index over the trade log, which takes a while with
many millions of trades. REST and WebSocket clients need no change. Going back to
0.4.1 works on the migrated database.

### Added

- `GET /v1/candles`: `closed=true`, `order=desc` and `format=ndjson`; every REST
  answer has an `ETag` and honours `If-None-Match`.
- `GET /v1/candles/latest`: the current candle of many symbols.
- `GET /v1/resample`: candles of any width, such as `3m`, `6h` or `1w`.
- `GET /v1/summary`: a range as one bar, with its average price.
- `GET /v1/indicators`: SMA, EMA, RSI, ATR, rolling VWAP, Bollinger bands, MACD.
- `GET /v1/volume-profile`: volume by price.
- `GET /v1/gaps`: ranges of missing minutes.
- `GET /v1/trades`: `side` and `min_notional` filters, and paging forward through
  the log with `from`, `to` and `cursor`.
- `GET /v1/ticker` and `/v1/tickers`: `window`; `/v1/tickers`: `sort` and `limit`.
- `/udf`: TradingView's data feed protocol.
- `GET /v1/stream`: live channels as server-sent events.
- WebSocket: `channels` and `*` to subscribe to many at once, `history`,
  `closed_only` and `throttle_ms` options, and the ops `ping` and `subscriptions`.
- `MDP_API_KEYS`: several named keys, counted by name.
- `MDP_RATE_LIMIT`: REST requests a minute per key or address.
- `MDP_WS_ORIGINS`, `MDP_WS_MAX_CLIENTS`, `MDP_WS_MAX_CHANNELS` and
  `MDP_WS_QUEUE_SIZE`.
- `MDP_GZIP`: compressed REST answers.
- Metrics for HTTP requests by route and status.
- OKX and Bitstamp, live and for repair and backfill.
- `MDP_SOURCE_URL` and `MDP_REPAIR_URL`: another address of the same exchange.
- `MDP_SYMBOL_ALIASES`: serve a venue's market under another symbol.
- `MDP_ENGINE_FIELDS` and `MDP_ENGINE_TS_UNIT`: read an engine's own event format.
- `MDP_MAX_PRICE_JUMP_PCT`: dead-letter bad prints with the reason `outlier`.
- `repair` and `backfill` wait out rate limits and server errors
  (`MDP_REPAIR_RETRIES`).
- `mdp export` and `mdp import`: candles and trades as CSV or JSON lines.
- `mdp verify [--fix]`: compare the higher timeframes with their 1m candles.
- `mdp check`: exit 1 if a symbol is behind, for cron and probes.
- `mdp tail` and `mdp gaps`: live frames and missing minutes in the terminal.
- `MDP_CANDLE_EVENTS`: closed candles on the Redis stream `mdp:candles`, at least
  once.
- `mdp webhook`: post them, signed, to `MDP_WEBHOOK_URL`.
- `MDP_TRADE_RETENTION_DAYS` and `MDP_CANDLE_RETENTION_DAYS`, applied by
  `mdp migrate`.
- `MDP_LOG_FORMAT=json`.

### Changed

- Faster, measured on one machine: the aggregator alone does 730,000 trades/s
  instead of 240,000, and the whole service 33,900 instead of 30,800. Candles
  closing together are rebuilt in one query (20 symbols at 00:00 UTC: 18 ms
  instead of 170), 5,000 candles from `/v1/candles` take 35 ms instead of 39, and
  repair asks for nearby gaps in one request.
- `mdp backfill` stores a long range week by week, so a failure keeps what was
  already loaded.
- `mdp migrate` replaces the trade log's primary key with a unique index that
  includes the symbol. Writes to the log wait while it is built.

### Fixed

- Two symbols' trades with the same number and the same timestamp are both
  counted; one used to be dropped as a duplicate.
- An engine's Redis stream entry is acknowledged only once its trades are
  written, so an ingester that dies no longer loses the ones it had queued.
- An engine's Redis stream that is quiet for 5 seconds no longer ends the
  ingester with a timeout.
- A crash during `repair` or `backfill` can no longer leave higher timeframes
  without the minutes just stored.
- A trade id with a NUL character or over 512 characters is dead-lettered
  instead of stalling the aggregator for good.
- Deeply nested JSON, or an unknown symbol that is not valid text, is
  dead-lettered instead of crash-looping the ingester.
- Volumes with more than 28 digits are summed exactly.
- Backfilling over more than about two months of compressed history no longer
  fails on Timescale's decompression limit.
- A failed request during repair keeps the gaps already fetched, and one
  symbol's error page no longer stops the repair of the others.
- `mdp repair --once` goes on after a symbol that fails, and then exits 1.
- `mdp backfill` with a bad timestamp prints an error instead of a traceback.
- Docker Compose: `MDP_API_PORT` in `.env` moves the port on the host only; the
  container used to move with it and was not reachable.
- `MDP_SYMBOLS` entries that are not `BASE-QUOTE` are refused at startup;
  before, every trade was dead-lettered. Repeated ones count once.
- SIGTERM ends every process in order, and the ingester writes what it has read;
  in a container they used to be killed after the grace period.
- WebSocket: a candle that closes with fewer trades than the subscribe snapshot
  is delivered, repeating a held subscription works at the limit, and a channel
  name ending in a newline or a deeply nested frame gets an error.

## [0.4.1] - 2026-12-27

- Search engines: canonical URL on the published web page.
- Web page: clearer layout on phones and desktop, and the 3D scene no longer runs behind the text.
- Web page and README: the timeframe count now says eight, matching the code.

## [0.4.0] - 2026-12-22

**Breaking:** two new timeframes, `vwap` in the candle payload, `next_cursor` in
`/v1/candles`, a new identity for Binance trades, and `bybit` for `MDP_SOURCE`
and `MDP_REPAIR_SOURCE`. Upgrading: stop the ingester and aggregator, run `mdp
migrate`, start them again.

### Added

- 30m and 2h timeframes; `mdp migrate` rolls existing 1m history up once.
- `vwap` on candles.
- Bybit spot: live trades and kline repair.
- `GET /v1/trades`, `GET /v1/tickers` and a `trades:{symbol}` WebSocket channel.
- `format=csv` and cursor pagination on `/v1/candles`.
- `mdp dlq purge` by reason or age, and `mdp status --json`.

### Changed

- **Behaviour:** a closing candle above 1m is rebuilt from its stored 1m
  candles, so it includes minutes written by repair or backfill.
- **Behaviour:** Binance `trade_id` is now `BTCUSDT:123`, and deduplication is by
  source, symbol and id. Do not run old and new ingesters side by side.
- **Behaviour:** a redelivered trade already in the log counts as a duplicate,
  not as a `late` dead letter.
- `mdp backfill` rolls up only the buckets its range reaches.
- Faster: the ticker is summed in the database (one symbol, 1440 minutes: 5.8 ms
  to 0.9 ms), checkpoints are saved in one statement (50 symbols: 6.6 ms to 0.9
  ms), and WebSocket clients subscribing together share one snapshot read.
  Measured locally against TimescaleDB in Docker.

### Fixed

- Trades from different symbols sharing a trade number are no longer dropped.
- A higher-timeframe candle still open during a repair no longer overwrites the
  repaired minutes when it closes.
- Redelivery after a commit no longer dead-letters counted trades as `late`.
- A non-UTF-8 engine entry or WebSocket frame no longer crash-loops the ingester.
- A `from`/`to` near the start of the calendar no longer returns 500.

## [0.3.0] - 2026-12-15

**Breaking:** the candle payload gains `buy_volume` and `sell_volume`, the
WebSocket now sends a snapshot on subscribe (and requires authentication when a
key is set), and there are two new timeframes. New settings: `MDP_API_KEY`,
`MDP_CORS_ORIGINS`, and `coinbase` for `MDP_SOURCE` and `MDP_REPAIR_SOURCE`.
Upgrading: stop the aggregator, run `mdp migrate`, restart.

### Added

- 15m and 4h timeframes, in REST, the WebSocket and `/v1/symbols`. `mdp
  migrate` rolls existing 1m history up into them once (stop the aggregator
  first); a candle open during the upgrade is completed from the stored minutes.
- Candles carry `buy_volume` and `sell_volume` (**candle payload change**),
  `null` when the source cannot supply the taker's side. `mdp migrate` adds the
  `candles.buy_volume` column; old checkpoints load as unknown.
- Subscribing to a WebSocket channel now sends the current candle after the
  `subscribed` reply (**WebSocket protocol change**).
- Optional API key (`MDP_API_KEY`, off by default) for `/v1` REST and the
  WebSocket: `X-API-Key` header, or an `auth` first message on the WebSocket.
- CORS allow-list for browser clients (`MDP_CORS_ORIGINS`, off by default).
- Coinbase: `MDP_SOURCE=coinbase` and `MDP_REPAIR_SOURCE=coinbase` (public
  endpoints, no key). Its history has no trade count (`trades: 0`), an
  approximated `quote_volume` and unknown buy/sell volume.
- `fill=flat` on `/v1/candles` (opt-in): flat candles between real ones, listed
  in a `filled` field. Without it the response and storage are as before.
- `GET /v1/ticker`: last price and 24h change, high, low and volume.
- `mdp status`: watermark, stream lag, gaps and dead-letter counts per symbol.
- `mdp dlq list` and `mdp dlq replay` for the dead-letter stream. Replay skips
  `late` entries and deletes an entry only after its trades were written back.

### Fixed

- After downtime, an aggregator with more than one batch of backlog no longer
  dead-letters the rest of it as `late`: the wall clock moves the watermark only
  once the stream is caught up.
- Coinbase `repair` paces its requests across gaps as well as within one, so many
  small gaps no longer trip the rate limit and discard the whole pass.

### Changed

- Python 3.12 and later are supported again (0.2.1 had required 3.15).
- Every dependency is at its latest release, and the minimum versions in
  `pyproject.toml` are raised to match.
- CI, releases and the Docker image use Python 3.15.3.

## [0.2.3] - 2026-12-08

### Changed

- Relicense from AGPL-3.0-only to BSD-3-Clause.

## [0.2.2] - 2026-12-03

### Changed

- CI runs only on pull requests to `main`; the Pages and release workflows use
  the current `actions/*` majors.

No change to the candle payload, the WebSocket protocol, the REST parameters or
any `MDP_*` setting.

## [0.2.1] - 2026-11-30

### Added

- A landing page (`web/landing`), published to GitHub Pages, with a Three.js
  hero and an overview of the pipeline, its API and its quick start.

## [0.2.0] - 2026-11-26

### Added

- `GET /v1/symbols` lists the symbols a deployment serves and the available
  timeframes, so a client can discover what to request.

### Changed

- Trade `price` and `qty` are limited to 38 digits and 18 decimal places. A
  trade outside that is rejected as `malformed` and dead-lettered; before, an
  absurd magnitude passed validation, failed the database insert on every
  redelivery and stalled the aggregator. Prices below `1e-18` are now refused.
- Docker base image is `python:3.15-slim`, and locked dependencies are updated.

### Fixed

- A WebSocket binary frame gets an error reply instead of dropping the
  connection.
- A Binance or Kraken frame with an out-of-range timestamp is rejected as
  `malformed` instead of crashing the ingest source.

## [0.1.2] - 2026-10-15

### Changed

- Locked dependencies updated: python-dotenv 1.2.4 and tzdata 2026.5, plus
  development tools. The Docker image picks these up; the package's own
  dependency ranges are unchanged.

## [0.1.1] - 2026-10-15

### Fixed

- A WebSocket client whose connection failed mid-send now always leaves the
  hub; before, its subscriptions and the client gauge leaked for good.
- The hub's Redis reader survives any error instead of only connection
  errors, so live updates no longer stop silently, and a failed Redis
  unsubscribe no longer aborts a client's disconnect half way.
- `from`/`to` outside the representable date range are refused with 422
  instead of failing with 500.
- `mdp ingest` and `mdp aggregate` close their Redis connection on exit.

## [0.1.0] - 2026-09-29

### Added

- A normalized trade schema with decimal-string prices, and deduplication on
  `(source, trade_id)` at ingest and in the trade log.
- Source adapters for the Binance and Kraken public WebSockets and for a
  matching engine's JSON events over WebSocket or a Redis stream, all behind
  one `TradeSource` protocol. Reconnects use exponential backoff with full
  jitter, and a watchdog catches silent connections.
- A seeded synthetic source for demos, tests and benchmarks.
- An event-time candle aggregator for 1m, 5m, 1h and 1d with a watermark,
  allowed lateness, a wall-clock idle advance, and dead-lettering of late
  trades.
- Redis Streams with consumer groups between ingest and aggregation, and a
  dead-letter stream with the reason and original payload of every refusal.
- TimescaleDB storage: a candles hypertable with idempotent snapshot upserts,
  a deduplicating trade log, and a per-symbol checkpoint written in the same
  transaction. Compression and retention policies.
- Restart recovery from consumer-group offsets, orphaned messages and the
  checkpoint.
- `GET /v1/candles`, the `/v1/ws` WebSocket with `candles:{symbol}:{tf}`
  channels fanned out from one Redis subscription per channel, `/healthz`,
  `/readyz` and `/metrics/`.
- Backfill from Binance and Kraken REST klines, and a repair job that finds
  minutes with no candle and fetches them, then rebuilds the closed higher
  timeframes.
- Prometheus metrics for throughput, lag, errors and fan-out, and a
  provisioned Grafana dashboard.
- The `mdp` command, a Dockerfile, and a docker compose stack that runs the
  whole pipeline on the synthetic source.
- Benchmarks for aggregator throughput, end-to-end latency and storage.

[Unreleased]: https://github.com/CtrlAltDevelop/mdp-outbox/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/CtrlAltDevelop/mdp-outbox/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/CtrlAltDevelop/mdp-outbox/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/CtrlAltDevelop/mdp-outbox/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/CtrlAltDevelop/mdp-outbox/compare/v0.2.3...v0.3.0
[0.2.3]: https://github.com/CtrlAltDevelop/mdp-outbox/compare/v0.2.2...v0.2.3
[0.2.2]: https://github.com/CtrlAltDevelop/mdp-outbox/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/CtrlAltDevelop/mdp-outbox/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/CtrlAltDevelop/mdp-outbox/compare/v0.1.2...v0.2.0
[0.1.2]: https://github.com/CtrlAltDevelop/mdp-outbox/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/CtrlAltDevelop/mdp-outbox/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/CtrlAltDevelop/mdp-outbox/releases/tag/v0.1.0
