"""Runtime settings, read from ``MDP_*`` environment variables (or a ``.env`` file)."""

from __future__ import annotations

import re
from typing import Annotated, Literal, Self

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from mdp.schema import SYMBOL_PATTERN
from mdp.timeframes import Timeframe

ENGINE_FIELDS = ("trade_id", "symbol", "price", "qty", "side", "ts")
_KEY_NAME = re.compile(r"[A-Za-z0-9_-]{1,64}")

type SourceName = Literal[
    "synthetic", "binance", "kraken", "coinbase", "bybit", "okx", "bitstamp", "engine"
]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="MDP_",
        env_file=".env",
        extra="ignore",
        hide_input_in_errors=True,  # a startup error must not log a key
    )

    redis_url: str = "redis://localhost:6379/0"
    database_url: str = "postgresql://mdp:mdp@localhost:5432/mdp"
    log_level: str = "INFO"
    log_format: Literal["text", "json"] = "text"

    # Canonical symbols this process handles, e.g. "BTC-USDT,ETH-USDT".
    symbols: Annotated[list[str], NoDecode] = Field(default_factory=lambda: ["BTC-USDT"])

    # Ingest
    source: SourceName = "synthetic"
    synthetic_rate: float = Field(default=20.0, gt=0, description="trades per second, all symbols")
    synthetic_seed: int = 7
    engine_url: str = Field(
        default="",
        description="ws://host/path, or redis://host:port/db#stream-key for a Redis stream",
    )
    source_url: str = Field(
        default="",
        pattern=r"^(wss?://[^\s?#]+)?$",
        description="another WebSocket endpoint of the exchange, e.g. a regional one",
    )
    symbol_aliases: Annotated[dict[str, str], NoDecode] = Field(
        default_factory=dict, description="our symbol=the venue's, e.g. BTC-USDT=BTC-USD"
    )
    max_price_jump_pct: float = Field(
        default=0, ge=0, description="dead-letter trades further than this from the last; 0 is off"
    )
    engine_fields: Annotated[dict[str, str], NoDecode] = Field(
        default_factory=dict, description="field names of the events, e.g. price=px,qty=sz"
    )
    engine_ts_unit: Literal["s", "ms", "us", "ns", "iso"] = "ms"
    engine_price_scale: int = 0
    engine_qty_scale: int = 0

    # Aggregate
    consumer: str = "aggregator-1"
    allowed_lateness_ms: int = Field(default=5_000, ge=0)
    idle_grace_ms: int = Field(default=2_000, ge=0)
    batch_size: int = Field(default=1_000, gt=0)

    candle_events: bool = Field(
        default=False, description="send closed candles to the mdp:candles stream, at least once"
    )

    # Storage, applied by `mdp migrate`; unset leaves what is there
    trade_retention_days: int | None = Field(default=None, ge=1, le=36_500)
    candle_retention_days: int | None = Field(
        default=None, ge=0, le=36_500, description="for every timeframe; 0 keeps them for good"
    )

    # Webhook
    webhook_url: SecretStr = Field(
        default=SecretStr(""), description="where `mdp webhook` posts closed candles"
    )
    webhook_secret: SecretStr = Field(default=SecretStr(""), description="signs each request")
    webhook_timeframes: Annotated[list[Timeframe], NoDecode] = Field(
        default_factory=list, description="e.g. 1h,1d; empty is all"
    )

    # Repair
    repair_source: Literal["binance", "kraken", "coinbase", "bybit", "okx", "bitstamp"] = "binance"
    repair_url: str = Field(
        default="", pattern=r"^(https?://[^\s?#]+)?$", description="another REST host of that venue"
    )
    repair_retries: int = Field(default=3, ge=0, le=10, description="per request to the venue")
    repair_interval_s: float = Field(default=60.0, gt=0)
    repair_lookback_minutes: int = Field(default=24 * 60, gt=0)

    # Serving
    api_host: str = "0.0.0.0"  # a container listens on every interface
    api_port: int = 8000
    api_key: SecretStr = Field(
        default=SecretStr(""), description="require this key on /v1; empty turns it off"
    )
    api_keys: Annotated[dict[str, SecretStr], NoDecode] = Field(
        default_factory=dict, description="more keys, as name:key,name:key"
    )
    rate_limit: int = Field(
        default=0, ge=0, description="REST requests a minute per key, or per address without keys"
    )
    gzip: bool = Field(default=False, description="compress REST answers for clients that ask")
    metrics_port: int = 9100

    cors_origins: Annotated[list[str], NoDecode] = Field(
        default_factory=list, description="browser origins allowed to call REST; empty is off"
    )

    ws_origins: Annotated[list[str], NoDecode] = Field(
        default_factory=list, description="browser origins allowed to open a WebSocket; empty: any"
    )
    ws_max_clients: int = Field(default=0, ge=0, description="live connections; 0 is no limit")
    ws_max_channels: int = Field(default=50, ge=1, le=10_000, description="per connection")
    ws_queue_size: int = Field(
        default=256, ge=2, le=100_000, description="frames a client may be behind"
    )

    @field_validator("webhook_url")
    @classmethod
    def _http_only(cls, value: SecretStr) -> SecretStr:
        if value.get_secret_value() and not re.match(r"https?://[^\s/]", value.get_secret_value()):
            raise ValueError("must be an http(s) URL")
        return value

    @field_validator("webhook_timeframes", mode="before")
    @classmethod
    def _split_timeframes(cls, value: object) -> object:
        if isinstance(value, str):
            return [part.strip() for part in value.split(",") if part.strip()]
        return value

    @field_validator("api_keys", mode="before")
    @classmethod
    def _split_keys(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        pairs = [part.strip().partition(":") for part in value.split(",") if part.strip()]
        names = [name for name, _, _ in pairs]
        # The value is not repeated in the message: it holds the keys.
        if any(not _KEY_NAME.fullmatch(name) or not key for name, _, key in pairs):
            raise ValueError("write keys as name:key,name:key; names are letters, digits, - and _")
        if len(set(names)) < len(names) or "default" in names:
            raise ValueError("key names must differ, and `default` is MDP_API_KEY")
        return {name: key for name, _, key in pairs}

    @field_validator("cors_origins", "ws_origins", mode="before")
    @classmethod
    def _split_origins(cls, value: object) -> object:
        if isinstance(value, str):
            # An Origin header never ends in "/", so a pasted URL must not either.
            return [part.strip().rstrip("/") for part in value.split(",") if part.strip()]
        return value

    @field_validator("symbol_aliases", "engine_fields", mode="before")
    @classmethod
    def _split_pairs(cls, value: object) -> object:
        if not isinstance(value, str):
            return value
        pairs = [part.split("=") for part in value.split(",") if part.strip()]
        if any(len(pair) != 2 for pair in pairs):
            raise ValueError("write pairs as name=value,name=value")
        return {name.strip(): given.strip() for name, given in pairs}

    @field_validator("symbol_aliases")
    @classmethod
    def _canonical_aliases(cls, value: dict[str, str]) -> dict[str, str]:
        aliases = {ours.upper(): theirs.upper() for ours, theirs in value.items()}
        names = [*aliases, *aliases.values()]
        if not all(re.fullmatch(SYMBOL_PATTERN[1:-1], s) for s in names):
            raise ValueError("both sides of an alias must be BASE-QUOTE, like BTC-USDT=BTC-USD")
        return aliases

    @field_validator("engine_fields")
    @classmethod
    def _known_fields(cls, value: dict[str, str]) -> dict[str, str]:
        if unknown := value.keys() - set(ENGINE_FIELDS):
            raise ValueError(f"unknown {sorted(unknown)}; there are {', '.join(ENGINE_FIELDS)}")
        return value

    @model_validator(mode="after")
    def _one_symbol_each(self) -> Self:
        """Two of ours on one of theirs would mix, or lose, trades."""
        theirs = [self.venue_symbol(s) for s in self.symbols]
        if len(set(theirs)) < len(theirs):
            raise ValueError("MDP_SYMBOL_ALIASES gives two symbols the same market")
        return self

    def venue_symbol(self, symbol: str) -> str:
        return self.symbol_aliases.get(symbol, symbol)

    @field_validator("symbols", mode="before")
    @classmethod
    def _split_symbols(cls, value: object) -> object:
        if isinstance(value, str):
            return [part.strip().upper() for part in value.split(",") if part.strip()]
        return value

    @field_validator("symbols")
    @classmethod
    def _canonical_symbols(cls, value: list[str]) -> list[str]:
        """Anything else would run, and dead-letter every trade."""
        bad = [s for s in value if not re.fullmatch(SYMBOL_PATTERN[1:-1], s)]
        if bad or not value:
            raise ValueError(f"symbols must be BASE-QUOTE, like BTC-USDT: {bad or 'none given'}")
        return list(dict.fromkeys(value))
