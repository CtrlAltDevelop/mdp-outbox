"""Runtime settings, read from ``MDP_*`` environment variables (or a ``.env`` file)."""

from __future__ import annotations

import re
from typing import Annotated, Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from mdp.schema import SYMBOL_PATTERN

type SourceName = Literal["synthetic", "binance", "kraken", "coinbase", "bybit", "engine"]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="MDP_", env_file=".env", extra="ignore")

    redis_url: str = "redis://localhost:6379/0"
    database_url: str = "postgresql://mdp:mdp@localhost:5432/mdp"
    log_level: str = "INFO"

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
    engine_price_scale: int = 0
    engine_qty_scale: int = 0

    # Aggregate
    consumer: str = "aggregator-1"
    allowed_lateness_ms: int = Field(default=5_000, ge=0)
    idle_grace_ms: int = Field(default=2_000, ge=0)
    batch_size: int = Field(default=1_000, gt=0)

    # Repair
    repair_source: Literal["binance", "kraken", "coinbase", "bybit"] = "binance"
    repair_interval_s: float = Field(default=60.0, gt=0)
    repair_lookback_minutes: int = Field(default=24 * 60, gt=0)

    # Serving
    api_host: str = "0.0.0.0"  # a container listens on every interface
    api_port: int = 8000
    api_key: SecretStr = Field(
        default=SecretStr(""), description="require this key on /v1; empty turns it off"
    )
    metrics_port: int = 9100

    cors_origins: Annotated[list[str], NoDecode] = Field(
        default_factory=list, description="browser origins allowed to call REST; empty is off"
    )

    @field_validator("cors_origins", mode="before")
    @classmethod
    def _split_origins(cls, value: object) -> object:
        if isinstance(value, str):
            # An Origin header never ends in "/", so a pasted URL must not either.
            return [part.strip().rstrip("/") for part in value.split(",") if part.strip()]
        return value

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
