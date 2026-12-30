# Market Data Pipeline

<p align="center">
  <a href="https://ctrlaltdev.me/mdp-outbox/">
    <img src="https://img.shields.io/badge/WEBSITE-Take_the_tour-0175C2?style=for-the-badge&logo=python&logoColor=white&labelColor=0F172A" alt="Website: take the tour" height="44">
  </a>
</p>

[![CI](https://github.com/CtrlAltDevelop/mdp-outbox/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/CtrlAltDevelop/mdp-outbox/actions/workflows/ci.yml?query=branch%3Amain "CI status on main")
[![Release](https://img.shields.io/github/v/release/CtrlAltDevelop/mdp-outbox)](https://github.com/CtrlAltDevelop/mdp-outbox/releases)
[![PyPI](https://img.shields.io/pypi/v/mdp-outbox)](https://pypi.org/project/mdp-outbox/ "Latest release on PyPI")
[![downloads](https://img.shields.io/pypi/dm/mdp-outbox)](https://pypistats.org/packages/mdp-outbox)
[![Python](https://img.shields.io/badge/python-3.12%2B-blue)](https://pypi.org/project/mdp-outbox/ "Supported Python versions")
![FastAPI](https://img.shields.io/badge/fastapi-%E2%89%A50.168-009688)
[![TimescaleDB](https://img.shields.io/badge/timescaledb-pg18-FDB515)](https://www.timescale.com/ "Candle and trade storage")
[![Redis](https://img.shields.io/badge/redis-streams-DC382D)](https://redis.io/docs/latest/develop/data-types/streams/ "Transport between ingest and aggregation")
[![License: BSD-3-Clause](https://img.shields.io/badge/license-BSD--3--Clause-blue.svg)](https://github.com/CtrlAltDevelop/mdp-outbox/blob/main/LICENSE "BSD-3-Clause License")
![Docker](https://img.shields.io/badge/docker-compose-2496ED)
[![last commit](https://img.shields.io/github/last-commit/CtrlAltDevelop/mdp-outbox/main)](https://github.com/CtrlAltDevelop/mdp-outbox/commits/main)

Ingest trades from exchanges and a matching engine, aggregate them into OHLCV
candles (1m, 5m, 15m, 30m, 1h, 2h, 4h, 1d) live and historically, and serve them over REST and
WebSocket. Built on asyncio, Redis Streams, TimescaleDB and FastAPI.

- **Event-time candles** with a watermark and allowed lateness. Trades that
  arrive shuffled or duplicated give the same candles as in-order ones.
- **An exactly-once effect** from at-least-once delivery: a deduplicating trade
  log, snapshot upserts and a checkpoint, all committed in one transaction.
- **Restart without loss**: consumer-group offsets, orphan claiming, and open
  candles rebuilt from the checkpoint in the database.
- **Adapters** for Binance, Kraken, Coinbase, Bybit, OKX and Bitstamp public
  WebSockets (reconnect with backoff and full jitter, heartbeat watchdog) and for any matching engine that
  publishes JSON over WebSocket or a Redis stream.
- **Gap detection and repair** from the exchanges' REST klines.
- **One Redis subscription per channel** fanned out in-process to any number of
  WebSocket clients, with slow clients cut off rather than buffered.
- **Prometheus metrics** and a provisioned Grafana dashboard.

## How the data flows

```mermaid
flowchart LR
    subgraph sources[Sources]
        BN[Binance WS]
        KR[Kraken WS]
        CB[Coinbase WS]
        EN[Matching engine<br/>WS or Redis stream]
        SY[Synthetic]
    end
    subgraph ingest[mdp ingest]
        AD[Adapter] --> NO[Normalizer<br/>validate, dedup]
    end
    sources --> AD
    NO -->|XADD| TS[("Redis stream<br/>mdp:trades:{symbol}")]
    NO -->|refused| DLQ[("Redis stream<br/>mdp:dlq")]
    TS -->|XREADGROUP| AG
    subgraph aggregate[mdp aggregate]
        AG[Aggregator<br/>watermark, 8 timeframes]
    end
    AG -->|late| DLQ
    AG -->|"one transaction:<br/>trade log + candles + checkpoint"| DB[(TimescaleDB)]
    AG -->|PUBLISH| PS{{"Redis pub/sub<br/>candles:{symbol}:{tf}"}}
    subgraph api[mdp api]
        REST["GET /v1/candles"]
        HUB[WebSocket hub<br/>/v1/ws]
    end
    DB --> REST
    PS --> HUB
    REST --> CH[ohlcv_chart]
    HUB --> CH
    EX[Exchange REST klines] --> RP[mdp repair]
    RP -->|missing minutes| DB
```

A candle update travels from the aggregator to a chart as a whole snapshot, so
a client that misses one is corrected by the next. History comes from REST.

## Quick start

```bash
docker compose up --build
```

This starts Redis, TimescaleDB, Prometheus, Grafana, a one-shot schema
migration and the three pipeline processes, fed by the deterministic synthetic
source for BTC-USDT and ETH-USDT.

| What | Where |
| --- | --- |
| REST | <http://localhost:8000/v1/candles?symbol=BTC-USDT&tf=1m> |
| WebSocket | `ws://localhost:8000/v1/ws` |
| API docs (OpenAPI) | <http://localhost:8000/docs> |
| Grafana, the "Market Data Pipeline" dashboard | <http://localhost:3000> |
| Prometheus | <http://localhost:9090> |

Host ports can be moved with `MDP_API_PORT`, `MDP_GRAFANA_PORT` and
`MDP_PROMETHEUS_PORT`. To follow a real exchange, copy `.env.example` to `.env`
and set:

```bash
MDP_SOURCE=binance            # or kraken, coinbase, bybit, okx, bitstamp
MDP_SYMBOLS=BTC-USDT,ETH-USDT # Kraken, Coinbase: BTC-USD,ETH-USD
```

Then start gap repair alongside: `docker compose --profile repair up --build`.

Without Docker, with Redis and TimescaleDB running somewhere:

```bash
uv sync
export MDP_REDIS_URL=redis://localhost:6379/0
export MDP_DATABASE_URL=postgresql://mdp:mdp@localhost:5432/mdp
uv run mdp migrate
MDP_METRICS_PORT=9101 uv run mdp ingest &
MDP_METRICS_PORT=9102 uv run mdp aggregate &
uv run mdp api
```

Every pipeline setting is an `MDP_*` environment variable. `.env.example`
lists them with their defaults, and `src/mdp/config.py` is the reference.

## Schema

### Trade

Every adapter produces this, and it is what travels through the stream.

```json
{
  "source": "binance",
  "symbol": "BTC-USDT",
  "trade_id": "6715234671",
  "price": "84106.09000000",
  "qty": "0.00007000",
  "side": "sell",
  "ts_exchange": "2026-09-26T18:09:12.678000Z",
  "ts_ingested": "2026-09-26T18:09:12.702114Z"
}
```

- Symbols are canonical `BASE-QUOTE`, uppercase. Adapters map venue names
  (`BTCUSDT`, `BTC/USD`) to them.
- `side` is the taker's side, the aggressor's.
- `(source, symbol, trade_id)` is the identity used for deduplication.
- Prices and quantities are decimal strings, never floats. Kraken sends JSON
  numbers, and its adapter parses them straight to `Decimal`.

### Candle

```json
{
  "symbol": "BTC-USDT",
  "tf": "1m",
  "time": 1790446140000,
  "open": "84106.09",
  "high": "84110.00",
  "low": "84101.20",
  "close": "84106.10",
  "volume": "3.46100000",
  "quote_volume": "291182.10406440",
  "buy_volume": "2.10400000",
  "sell_volume": "1.35700000",
  "vwap": "84104.57",
  "trades": 443,
  "closed": false
}
```

- `time` is the bucket's open time in epoch milliseconds, UTC. Buckets align to
  UTC boundaries, so a 1d candle runs from midnight to midnight UTC.
- `closed` becomes `true` once the watermark passes the bucket's end, and the
  candle does not change after that. Until then, each update replaces the
  previous one with the same `time`.
- `buy_volume` and `sell_volume` split `volume` by the taker's side. Both are
  `null` when it is unknown: Kraken and Coinbase history, candles stored before this split
  existed, a candle that was open during that upgrade, and any higher timeframe
  rolled up from such a minute.
- `vwap` is `quote_volume / volume`, `null` when the volume is zero. Where a
  venue's history only approximates `quote_volume` (Kraken, Coinbase), so does it.
- A minute with no trades has no candle (see ADR 0005).

In TimescaleDB, `candles` is a hypertable keyed on `(symbol, tf, bucket)`,
`trades` is the deduplicating trade log keyed on `(source, symbol, trade_id, ts)` and
kept for seven days, and `aggregator_state` is the per-symbol checkpoint. See
[`src/mdp/storage/schema.sql`](src/mdp/storage/schema.sql).

**Upgrading to 15m and 4h.** Stop `mdp aggregate`, run `mdp migrate` (which
rolls your 1m history up into both, once), then start the new aggregator, which
completes the still-open buckets from the stored minutes. Where history begins
mid-bucket, that first candle holds only the minutes there are.

**Upgrading to 0.4.** Stop `mdp ingest` and `mdp aggregate`, run `mdp migrate`
(which rolls 1m history up into 30m and 2h once, and indexes the trade log),
then start them again. Do not run an old and a new ingester side by side:
Binance trade ids now carry the symbol, so the two would not deduplicate.

## API

**API key (optional).** With `MDP_API_KEY` set (ASCII), every `/v1` and `/udf` request
needs it: REST in the `X-API-Key` header (401 otherwise); the WebSocket in the
same header or, from a browser, which cannot set one, as the first message
`{"op": "auth", "key": "..."}`, answered with `{"op": "authenticated"}`. A wrong
key, or ten seconds of silence, closes the socket with code 1008. It is never
accepted in the URL, so it stays out of access logs. `/healthz`, `/readyz`,
`/metrics/` and `/docs` stay open. It is a shared secret, not TLS: without TLS
in front, it travels in clear text.

**Several keys.** `MDP_API_KEYS=web:key1,bot:key2` accepts more keys beside `MDP_API_KEY`.
Requests are counted by name in `mdp_api_client_requests_total`, and a key can be replaced
without touching the others: add the new one, move the client, remove the old one.

**Rate limit (optional).** `MDP_RATE_LIMIT=600` allows each key, or each address when no key is
set, that many REST requests a minute; more get a 429 with `Retry-After`. The count is in
Redis, so all API processes share it, and nobody is limited while Redis is down. Behind a
proxy, set uvicorn's `FORWARDED_ALLOW_IPS`, or every client has the proxy's address.

**Live connections (optional).** `MDP_WS_MAX_CLIENTS` caps WebSockets and event streams per
process. `MDP_WS_ORIGINS` lists the sites whose pages may open a WebSocket; clients that are not
browsers send no origin and are not affected.

**Compression (optional).** `MDP_GZIP=true` compresses REST answers for clients that accept it.

**CORS (optional).** `MDP_CORS_ORIGINS` is a comma-separated list of browser
origins allowed to call the REST API; empty, the default, sends no CORS headers.
It does not restrict WebSockets, which browsers do not subject to CORS: use
`MDP_WS_ORIGINS` or the API key for that.


### `GET /v1/candles`

| Parameter | | |
| --- | --- | --- |
| `symbol` | required | a configured symbol, e.g. `BTC-USDT` |
| `tf` | required | `1m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h` or `1d` |
| `from` | optional | epoch ms or ISO 8601; defaults to `limit` buckets before `to` |
| `to` | optional | epoch ms or ISO 8601, exclusive; defaults to now |
| `limit` | optional | 1 to 5000, default 1000 |
| `fill` | optional | `flat` fills holes; off by default |
| `cursor` | optional | `next_cursor` of the previous page; replaces `from` |
| `format` | optional | `json` (default), `csv` or `ndjson` (one candle a line) |
| `closed` | optional | `true` leaves out candles that can still change |
| `order` | optional | `asc` (default) or `desc`, newest first; `from` is then open unless given, and `cursor` replaces `to` |

With `fill=flat`, a bucket with no candle gets one at the previous close with
zero volume and `trades: 0`, and the response lists those in `filled` (epoch
ms). It is made at read time; storage keeps the gap (ADR 0005). It cannot tell a
quiet market from a past outage, which is why it is opt-in and marked, but it
never extends past the newest stored candle, so a feed that is down now is not
hidden. `limit` counts filled candles too.

```bash
curl 'http://localhost:8000/v1/candles?symbol=BTC-USDT&tf=5m&from=2026-09-26T00:00:00Z&limit=3'
```

```json
{"symbol": "BTC-USDT", "tf": "5m", "candles": [{"symbol": "BTC-USDT", "tf": "5m", "time": 1790380800000, "...": "..."}]}
```

When the range holds more than `limit` candles the response has a
`next_cursor`: repeat the request with it as `cursor` until it is `null`. With
`format=csv` or `ndjson` the cursor is in the `X-Next-Cursor` header instead.

Every REST answer has an `ETag`. Send it back as `If-None-Match` and an unchanged
answer comes as an empty 304.

It returns 404 for a symbol this deployment does not serve, and 422 for a bad
timeframe or range.

### `GET /v1/candles/latest`

`?tf=1m&symbols=BTC-USDT,ETH-USDT`: the current candle of each symbol in one request,
as `{"tf": "1m", "candles": {"BTC-USDT": {...}}}`. Without `symbols`, all of them.

### `GET /v1/resample`

`?symbol=BTC-USDT&interval=6h`: candles of any width in minutes, hours, days or weeks
(`3m`, `45m`, `6h`, `1w`; at most `366d`), made from the stored ones at read time. Weeks
start on Monday and everything else counts from the epoch, in UTC. Buckets are whole:
the ones that open between `from` and `to`. `limit` (default 500) sets how far back
`from` is by default; a range holds at most 1000 buckets.

### `GET /v1/summary`

`?symbol=BTC-USDT&from=...&to=...`: a range as one bar, with its `change` and the volume-weighted
average price since `from` in `bar.vwap`. The last 24 hours by default, at most 366 days.

### `GET /v1/indicators`

`?symbol=BTC-USDT&tf=1h&name=sma:20&name=macd`: indicators at the newest `limit` candles
(default 200, at most 1000) before `to`. Repeat `name`, up to ten times.

| `name` | | Lines |
| --- | --- | --- |
| `sma:20`, `ema:20` | moving averages of the close | one |
| `rsi:14`, `atr:14` | with Wilder's smoothing | one |
| `vwap:20` | volume-weighted price over the last 20 candles | one |
| `bb:20:2` | Bollinger bands | `bb:20:2`, `...:upper`, `...:lower` |
| `macd:12:26:9` | | `macd:12:26:9`, `...:signal`, `...:histogram` |

The numbers shown are the defaults and may be left out. A value is `null` until there is
enough history; smoothed ones are started five periods earlier than the first one returned.

### `GET /v1/volume-profile`

`?symbol=BTC-USDT&bins=24`: volume by price over the logged trades, in up to 200 equal steps,
with the taker's side and the busiest step as `point_of_control`. The last hour by default, at
most 24 hours. Minutes that a repair recovered as candles have no trades to count.

### `GET /v1/gaps`

`?symbol=BTC-USDT&from=...`: ranges of minutes without a candle, `start` inclusive and `end`
exclusive. The last 24 hours by default, at most 31 days. A quiet minute is one too (ADR 0005).

### `GET /v1/ticker`

`?symbol=BTC-USDT`: the rolling last 24 hours, computed from 1m candles.

```json
{"symbol": "BTC-USDT", "time": 1790446140000, "last": "84106.10", "change": "-120.40", "change_percent": "-0.1429", "high": "84512.00", "low": "83790.55", "volume": "1523.10400000", "quote_volume": "128104512.11"}
```

`change` is measured from the open of the first candle in the window (less than
24 hours back if history is shorter); `time` is the newest candle's. 404 for an
unknown symbol, or when nothing traded in the window. `window=1h` (up to `7d`) replaces the
24 hours.

### `GET /v1/tickers`

`{"tickers": [...]}`: the above for every symbol, leaving out any that did not
trade in the window. `window` works here too, `sort` (`change_percent`, `volume` or
`quote_volume`) puts the largest first and `limit` keeps the top ones.

### `GET /v1/trades`

`?symbol=BTC-USDT&limit=100` (at most 1000): the newest counted trades, oldest
first, as `{"symbol": ..., "trades": [...]}`. Late trades are not among them,
and the log keeps seven days.

`side=buy` and `min_notional=100000` (price times quantity) keep only matching trades. With
`from`, and optionally `to`, it pages forward through the log instead: repeat the request with
`next_cursor` as `cursor`, and the same `to` and filters, until it is `null`.

### `GET /v1/symbols`

The symbols this deployment serves and the available timeframes, so a client
can discover what to ask for.

```json
{"symbols": ["BTC-USDT"], "timeframes": ["1m", "5m", "15m", "30m", "1h", "2h", "4h", "1d"]}
```

### TradingView

`/udf` speaks TradingView's Universal Data Feed protocol: give their charting library
`new Datafeeds.UDFCompatibleDatafeed("http://localhost:8000/udf")`. It serves 1 minute to 1
week. An API key applies here too, so with one set, a proxy must add the header.

### `GET /v1/stream`

`?channel=candles:BTC-USDT:1m&channel=trades:BTC-USDT`: the frames of the WebSocket below as
server-sent events, for `curl -N`, serverless functions or an `EventSource`. Each starts with
the current candle, and a comment every 15 seconds keeps proxies from closing it. It takes
`closed_only` and `throttle_ms` too. An `EventSource` cannot send an API key.

### WebSocket `/v1/ws`

Channels are named `candles:{symbol}:{tf}` or `trades:{symbol}`. A client may
hold up to 50 (`MDP_WS_MAX_CHANNELS`). A `trades:` frame's `data` is an array: the trades newly counted
in one batch. It has no snapshot and is at most once; use `GET /v1/trades` to
catch up.

```jsonc
// client to server
{"op": "subscribe", "channel": "candles:BTC-USDT:1m"}
{"op": "unsubscribe", "channel": "candles:BTC-USDT:1m"}

// server to client
{"op": "subscribed", "channel": "candles:BTC-USDT:1m"}
{"channel": "candles:BTC-USDT:1m", "data": { /* a candle, as above */ }}
{"op": "error", "channel": "candles:DOGE-USDT:1m", "error": "unknown channel"}
```

`*` stands for every symbol, and `channels` takes several at once: all of them or, if one is
refused, none. The reply then lists them in `channels`.

```jsonc
{"op": "subscribe", "channels": ["candles:*:1m", "candles:BTC-USDT:1h"]}
{"op": "subscriptions"} // {"op": "subscriptions", "channels": [...]}: what you hold
{"op": "ping"}          // {"op": "pong", "time": 1790446152678}: server time in ms
```

Candle subscriptions take three options:

| Option | |
| --- | --- |
| `"history": 200` | sends the newest closed candles first, in one frame `{"channel": ..., "history": [...]}`; at most 5000 over all channels of the request |
| `"closed_only": true` | sends a candle only once it closes, and no current one on subscribing |
| `"throttle_ms": 1000` | sends an open candle at most this often (100 to 60000), always the newest; a closing one is never delayed |

Subscribing again to a channel changes its options.

On subscribing, after the `subscribed` reply, the server sends the current
candle (same frame as a live update) if the channel has one: an open one, or the
one for the present bucket. It never follows a newer live update; when one gets
there first, the snapshot is skipped.

The recommended client flow is to load history over REST, subscribe, then
replace or append by `time`. A client that falls more than 256 frames behind
(`MDP_WS_QUEUE_SIZE`) is closed with code 1013, and should reconnect and reload.

### Health and metrics

- `GET /healthz`: liveness, always `{"status": "ok"}` while the process runs.
- `GET /readyz`: readiness, pinging Redis and the database; 503 if either fails.
- `GET /metrics/`: Prometheus metrics for the API process, with the count and time of
  requests by route. The ingest,
  aggregate and repair workers serve theirs on `MDP_METRICS_PORT` (9100).

## Using it with `ohlcv_chart`

[`ohlcv_chart`](https://pub.dev/packages/ohlcv_chart) draws `KLineEntity`
objects. The candle payload keeps the field names and units it uses where it
can (`time` in ms, `open`, `high`, `low`, `close`), and the rest maps one to
one:

| Pipeline | `KLineEntity` |
| --- | --- |
| `time` (epoch ms, UTC) | `dateTime` |
| `open`, `high`, `low`, `close` | `open`, `high`, `low`, `close` |
| `volume` | `vol` |
| `quote_volume` | `amount` |

The numbers arrive as decimal strings, so they go through `double.parse`
rather than `KLineEntity.fromJson`, which expects JSON numbers:

```dart
import 'dart:convert';

import 'package:ohlcv_chart/ohlcv_chart.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

KLineEntity toKLine(Map<String, dynamic> c) => KLineEntity.fromCustom(
      open: double.parse(c['open'] as String),
      high: double.parse(c['high'] as String),
      low: double.parse(c['low'] as String),
      close: double.parse(c['close'] as String),
      vol: double.parse(c['volume'] as String),
      amount: double.parse(c['quote_volume'] as String),
      dateTime: DateTime.fromMillisecondsSinceEpoch(c['time'] as int, isUtc: true),
    );

/// Apply one live update: the same `time` replaces the last candle, a new one appends.
void onFrame(List<KLineEntity> candles, String frame) {
  final data = (jsonDecode(frame) as Map<String, dynamic>)['data'];
  if (data == null) return; // a subscribe ack
  final next = toKLine(data as Map<String, dynamic>);
  if (candles.isNotEmpty && candles.last.dateTime == next.dateTime) {
    candles[candles.length - 1] = next;
  } else {
    candles.add(next);
  }
  DataUtil.calculate(candles); // refresh the indicators before repainting
}

final channel = WebSocketChannel.connect(Uri.parse('ws://localhost:8000/v1/ws'))
  ..sink.add(jsonEncode({'op': 'subscribe', 'channel': 'candles:BTC-USDT:1m'}));
```

## Coinbase

`MDP_SOURCE=coinbase` follows the public Coinbase Exchange feed
(`matches` and `heartbeat` channels), and `MDP_REPAIR_SOURCE=coinbase` uses its
public `GET /products/{product_id}/candles` for `repair` and `backfill`. Neither
needs a key. Symbols are Coinbase product ids, e.g. `BTC-USD`. See the known
limitations for what its history lacks.

## Bybit

`MDP_SOURCE=bybit` follows the public spot `publicTrade` topic, and
`MDP_REPAIR_SOURCE=bybit` uses `/v5/market/kline`. Neither needs a key. Symbols
map by dropping the dash (`BTC-USDT` is `BTCUSDT`). Its history has no trade
count (stored as 0) and no taker side.

## OKX and Bitstamp

`MDP_SOURCE=okx` follows the public spot `trades-all` channel and `MDP_REPAIR_SOURCE=okx` uses
`/api/v5/market/history-candles`. Symbols are OKX instrument ids, e.g. `BTC-USDT`.

`MDP_SOURCE=bitstamp` follows the public `live_trades` channels and
`MDP_REPAIR_SOURCE=bitstamp` uses `/api/v2/ohlc`. `BTC-USD` is `btcusd` there. Bitstamp does not
report a pair that does not exist: it just never trades.

Neither needs a key. The history of both has no trade count (stored as 0) and no taker side, and
Bitstamp's has no quote volume, so `quote_volume` is approximated as for Coinbase.

## Adjusting a source

- **Another address.** `MDP_SOURCE_URL` (WebSocket) and `MDP_REPAIR_URL` (REST) replace the
  venue's address, e.g. for a regional site: `MDP_SOURCE_URL=wss://stream.binance.us:9443/stream`
  with `MDP_REPAIR_URL=https://api.binance.us`.
- **Another name.** `MDP_SYMBOL_ALIASES=BTC-USDT=BTC-USD` follows, repairs and backfills the
  venue's `BTC-USD` and stores it as `BTC-USDT`. Set it for every process.
- **Bad prints.** `MDP_MAX_PRICE_JUMP_PCT=20` dead-letters a trade priced more than 20% away from
  the last one, with the reason `outlier`, so that it cannot mark a candle's high or low. Ten in a
  row that agree with each other are taken for a real move: from then on they are accepted, and
  `mdp dlq replay --reason outlier` brings back the others while their minute is still open.
- **Rate limits.** `repair` and `backfill` repeat a request up to `MDP_REPAIR_RETRIES` (3) times
  after a 429, a server error or a lost connection, waiting as `Retry-After` says.

## The matching engine adapter

`MDP_SOURCE=engine` reads trade events from an engine over WebSocket
(`MDP_ENGINE_URL=ws://engine:8080/events`) or from a Redis stream through a
consumer group (`MDP_ENGINE_URL=redis://engine-redis:6379/0#engine:events`).
The default format expects integer ticks and lots:

```json
{"type": "trade", "trade_id": 812, "symbol": "BTC-USDT", "price": 8410609, "qty": 7, "taker_side": "sell", "ts": 1790446152678}
```

`MDP_ENGINE_PRICE_SCALE` and `MDP_ENGINE_QTY_SCALE` give the implied decimal
places. An engine that names things differently needs no code:
`MDP_ENGINE_FIELDS=price=px,qty=sz,side=aggressor` (also `trade_id`, `symbol`, `ts`) and
`MDP_ENGINE_TS_UNIT` (`s`, `ms`, `us`, `ns` or `iso`). Events of any other `type`
(order accepted, order cancelled) are skipped, so the adapter can read the engine's
whole event stream.

## Operating it

- **Status** at a glance: `mdp status` prints, per configured symbol, the last
  checkpointed watermark, stream lag and pending entries, missing minutes within
  `MDP_REPAIR_LOOKBACK_MINUTES`, and dead-letter counts by reason.
- **Check** for cron and probes: `mdp check` exits 1 and says why if a symbol's
  watermark is over 5 minutes behind (`--max-age`), over 10,000 stream entries are
  unread (`--max-lag`), or, if given, over `--max-missing` minutes are missing.
- **Watch** live frames: `mdp tail 'candles:*:1m' trades:BTC-USDT`.
- **Gaps**: `mdp gaps [SYMBOL] [--from T] [--to T]` lists the missing ranges.
- **Verify** that the higher timeframes follow from the stored minutes:
  `mdp verify [SYMBOL] [--from T] [--to T]`, by default the last week. It exits 1 if
  one differs; `--fix` rebuilds it.
- **Dead letters** are in the `mdp:dlq` stream, each with a `reason`
  (`malformed`, `unknown_symbol`, `future`, `outlier`, `late`), `stage`, `source`,
  `detail` and the original `payload`:
  `mdp dlq list [--reason R] [--limit N]`.
- **Purge** what will not be replayed: `mdp dlq purge --reason late`,
  `--older-than 7d` (`s`, `m`, `h` or `d`), or both. One of them is required.
  `mdp status --json` prints the status for scripts.
- **Replay** what is accepted now, after a parser fix or a newly configured
  symbol: `mdp dlq replay [--reason R]`. An entry leaves the stream only after
  its trades were written back; one that is still refused stays. `late` entries
  are never replayed, and a replayed trade whose minute has since closed is
  dead-lettered again as `late` (use `mdp backfill` to correct history).
- **Backfill** a range from the exchange, overwriting what is there:
  `mdp backfill BTC-USDT 2026-09-01T00:00:00Z 2026-09-02T00:00:00Z`.
- **Repair once**: `mdp repair --once` prints, for each symbol, what was
  missing and what was recovered, and exits 1 if a symbol failed.
- **Retention**: trades are kept for 7 days and candles for good.
  `MDP_TRADE_RETENTION_DAYS` and `MDP_CANDLE_RETENTION_DAYS` (all timeframes alike;
  0 is for good) change that at the next `mdp migrate`; left unset, they change
  nothing. Rows past the limit are deleted for good.
- **Logs** as one JSON object a line: `MDP_LOG_FORMAT=json`.
- **Scaling out**: run one aggregator per group of symbols, each with its own
  `MDP_SYMBOLS` and `MDP_CONSUMER`. A symbol must belong to exactly one
  (ADR 0003).

The Grafana dashboard covers ingest and aggregation throughput,
trade-to-publish latency (p50 and p99), watermark delay, stream backlog,
reconnects, dead letters by reason, duplicates, missing and repaired minutes,
and WebSocket clients and frames.

### Moving data in and out

```bash
mdp export candles BTC-USDT --tf 1h --from 2026-09-01 --to 2026-10-01 > candles.csv
mdp export trades BTC-USDT --format ndjson > trades.ndjson   # the last day
mdp import candles candles_1m.csv
mdp import trades recorded.csv --symbol BTC-USDT
```

Files are CSV with a header, or JSON lines, with the field names of the
[schema](#schema). Only closed candles are exported. `import candles` takes 1m candles;
`import trades` makes them from a recording sorted by time, by the rules of the live
path. Both replace the minutes they cover and rebuild the higher timeframes, so a
minute the recording holds only a part of is replaced by that part. Minutes the
aggregator has not closed yet are skipped. Imported trades do not enter the trade log.

### Closed candles as events

Pub/sub drops what nobody is listening to. With `MDP_CANDLE_EVENTS=true`, the aggregator
also adds every candle it closes to the Redis stream `mdp:candles` (one field, `data`: the
candle as JSON; the last 100,000 or so are kept). It queues them in the transaction that
writes the candles, so a crash loses none; it can repeat some, which `symbol`, `tf` and
`time` tell apart. Candles from `repair`, `backfill` and `import` are not events.

`mdp webhook` (`docker compose --profile webhook up`) posts them to `MDP_WEBHOOK_URL` as
`{"candles": [...]}`, in order, up to 100 at a time, and only those in
`MDP_WEBHOOK_TIMEFRAMES` if it is set. Any answer but a 2xx is tried again after 1 s,
then 2 s, up to a minute, and nothing later is sent before it. With `MDP_WEBHOOK_SECRET`
set, `X-MDP-Signature` is `sha256=` and the hex HMAC-SHA256 of
`{X-MDP-Timestamp}.{body}`; refuse old timestamps to stop replays. Run one.

### Upgrading to 0.5

1. Stop `ingest` and `aggregate`. The trades of an exchange's feed are not received
   meanwhile; `mdp repair` fills those minutes.
2. Run `mdp migrate` with the new version. It builds a unique index over the trade log,
   which takes a while if there are many millions of trades, then drops the old primary
   key.
3. Start everything on the new version.

Clients need no change. Going back to 0.4.1 works on the migrated database, without
restoring anything; only its fix for two symbols sharing a trade number is lost.

## Performance

Measured on the development machine: Windows 11, Python 3.14.7, with Redis 7
and TimescaleDB (latest-pg16) in Docker Desktop. It is a slow machine (a
million `dict.get` calls take 0.13 to 0.18 s, several times longer than on a
typical laptop), so read these as a floor. `make bench` reruns all three.

**Throughput** (`bench/aggregator.py`): 200,000 synthetic trades over 4
symbols in batches of 1,000; the median and range of four runs.

| Stage | What it includes | trades/s |
| --- | --- | --- |
| core | the aggregator alone, the four timeframes it then had | 62,000 (55,000 to 78,000) |
| decode | plus JSON decoding and validation of each trade | 36,000 (23,000 to 43,000) |
| service | the whole service: `XREADGROUP`, the trade log, candles and checkpoint in one transaction, publish, `XACK` | 6,300 (4,400 to 7,300) |

The service is bound by the trade-log insert, which takes 55 to 65 ms of
server time per 1,000 rows here. A plain Postgres table on the same setup
takes 43 to 50 ms, so the cost is mostly this machine and Docker Desktop, not
the hypertable. The log is what makes redelivery safe (ADR 0002).

**End to end** (`bench/latency.py`): from a trade's exchange timestamp to the
candle update that includes it arriving on a WebSocket client, through ingest,
Redis, the aggregator's transaction, pub/sub and the API hub. 50 trades/s for
60 s, about 2,000 updates per run, two runs:

| | run 1 | run 2 |
| --- | --- | --- |
| p50 | 22.3 ms | 20.3 ms |
| p90 | 36.1 ms | 32.2 ms |
| p99 | 56.1 ms | 47.7 ms |

**Storage** (`bench/storage.py`): 30 days of 1m candles for one symbol
(43,200 rows), plus their 5m, 1h and 1d rollups (9,390 rows), take 10.88 MiB
in the `candles` hypertable, and 2.62 MiB once compressed: 4.2 times smaller.

## Development

```bash
uv sync
make services   # Redis on 56380 and TimescaleDB on 55433, in Docker
make check      # ruff, ruff format --check, mypy --strict, pytest
```

The tests use the real Redis at `REDIS_URL` when it answers, and fakeredis
otherwise. Tests that need TimescaleDB are marked `timescale` and skipped,
with a reason, when `DATABASE_URL` does not answer. The store contract tests
run against both the in-memory store and TimescaleDB.

What the suite pins down:

- OHLCV at minute boundaries; minutes without trades get no candle.
- Shuffled trades within the allowed lateness give the same candles as
  in-order ones. So does sending every trade twice, and so does any batch size.
- A crash before the commit, or between the commit and the acknowledgement,
  followed by a restart under a new consumer name, gives the same candles as
  an uninterrupted run. A restart in the middle of a minute closes that minute
  correctly.
- Adapter contract tests replay frames recorded from the exchanges' live feeds
  and REST APIs. Nothing in the suite touches the network.
- The reconnect loop's backoff, resubscription and silence watchdog; the
  hub's shared subscriptions and slow-client cut-off; the REST and WebSocket
  APIs.

## Design decisions

| ADR | |
| --- | --- |
| [0001](docs/adr/0001-watermark-and-allowed-lateness.md) | Close candles on an event-time watermark; dead-letter what arrives later |
| [0002](docs/adr/0002-idempotent-writes.md) | Exactly-once effect from snapshot upserts and a deduplicating trade log |
| [0003](docs/adr/0003-redis-streams-over-kafka.md) | Redis Streams, not Kafka, between ingest and aggregation |
| [0004](docs/adr/0004-higher-timeframes.md) | Higher timeframes computed in the stream; repair rolls them up in SQL |
| [0005](docs/adr/0005-no-candles-for-empty-minutes.md) | No candle for a minute without trades, so a missing row always means a gap |

## Known limitations

- **Static partitioning.** A symbol belongs to one aggregator, assigned by
  configuration. There is no automatic failover or rebalancing; a replacement
  process picks up where the old one stopped.
- **One source per symbol.** Two sources feeding the same canonical symbol
  would be merged into one candle. Use distinct symbols per venue.
- **Late trades are not applied.** A trade later than the allowed lateness is
  dead-lettered, and closed candles are never amended from the stream. The
  exchange's klines, through `mdp backfill`, are the way to correct history.
- **The wall-clock watermark assumes the clocks agree** within
  `allowed_lateness + idle_grace`. A source running further behind has its
  trades judged late.
- **Redis bounds retention.** An aggregator down long enough for its stream to
  be trimmed loses those trades. Gap repair can refill the minutes only for
  exchanges with a klines API.
- **Coinbase history is thinner.** Its candles carry no trade count (stored as
  `trades: 0`) and no quote volume (approximated as `(high + low + close) / 3 *
  volume`), and no taker side. Its WebSocket may drop messages; repair fills
  only minutes with no candle at all, so use `mdp backfill` over a suspect range.
- **Repair coverage.** Kraken's OHLC endpoint serves only its latest 720
  minutes. The synthetic and engine sources have no history to repair from.
- **Pub/sub is fire-and-forget.** A WebSocket client can miss updates during a
  Redis blip, including a candle's closing snapshot. The next update corrects
  an open candle, and REST and `mdp:candles` have the closed one.
- **No TLS** on the API, authentication is by optional shared keys, and the
  compose file's credentials are demo values. Put it behind a gateway before
  exposing it.

## Project layout

```text
src/mdp/
  schema.py         Trade and Candle, the two wire shapes
  timeframes.py     bucket arithmetic in epoch milliseconds
  normalizer.py     validation, dedup window, rejection reasons
  sources/          one module per venue, matching engine, synthetic; the reconnecting feed
  ingest.py         source to Redis stream
  aggregator.py     the stateful, I/O-free candle aggregator
  aggregation.py    the service around it: read, transact, publish, acknowledge
  storage/          the Store protocol, TimescaleDB and in-memory stores, schema.sql
  hub.py, api.py    WebSocket fan-out, REST, health
  backfill.py       klines clients, gap detection and repair
  klines.py         more klines clients, aliases and retries
  analytics.py      latest, resample, summary, gaps, indicators, volume profile
  market.py         trades and tickers
  udf.py, sse.py    the TradingView feed and server-sent events
  access.py         keys, rate limit
  tools.py          export, import, verify, gaps, tail, check
  webhook.py        closed candles to an HTTP endpoint
  metrics.py        Prometheus metrics
  cli.py            the mdp command
bench/              throughput, latency and storage benchmarks
ops/                Prometheus config, Grafana provisioning and dashboard
docs/adr/           architecture decision records
```

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md). Changes are listed in [CHANGELOG.md](CHANGELOG.md).

## License

[BSD-3-Clause](https://github.com/CtrlAltDevelop/mdp-outbox/blob/main/LICENSE) © 2026 Mohammad Zarif
