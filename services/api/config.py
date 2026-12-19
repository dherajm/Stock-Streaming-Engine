"""Configuration for the API service (environment prefix ``API_``)."""

from __future__ import annotations

import os
from typing import Any

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_SYMBOLS = "AAPL,MSFT,NVDA,GOOG,AMZN,TSLA,META,AMD"


class ApiConfig(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="API_", env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    @model_validator(mode="before")
    @classmethod
    def shared_env_fallbacks(cls, data: Any) -> Any:
        if isinstance(data, dict):
            for field_name, env_name in (
                ("redis_url", "REDIS_URL"),
                ("kafka_bootstrap_servers", "KAFKA_BOOTSTRAP_SERVERS"),
            ):
                if field_name not in data and not os.getenv(f"API_{field_name.upper()}"):
                    val = os.getenv(env_name)
                    if val:
                        data[field_name] = val
        return data

    host: str = Field(default="0.0.0.0")
    port: int = Field(default=8000, gt=0, lt=65536)
    redis_url: str = Field(default="redis://localhost:6379/0")
    kafka_bootstrap_servers: str = Field(default="localhost:9092")
    signals_topic: str = Field(default="market.signals")
    signals_consumer_enabled: bool = Field(
        default=True, description="Consume market.signals to push live signal updates."
    )
    consumer_group_prefix: str = Field(
        default="market-api",
        description="Each API instance uses its own group (<prefix>-<uuid>) so every "
        "instance receives every signal and never touches the processor group.",
    )
    symbols: list[str] | str = Field(
        default=DEFAULT_SYMBOLS,
        description="Symbols accepted for subscription even before data exists in Redis.",
    )
    poll_interval_seconds: float = Field(
        default=0.25, gt=0, description="How often WebSocket market updates are pushed."
    )
    max_symbols_per_client: int = Field(default=50, gt=0)
    max_message_bytes: int = Field(default=4096, gt=0)
    send_timeout_seconds: float = Field(
        default=2.0, gt=0, description="Slow WebSocket clients are disconnected after this."
    )
    cors_origins: list[str] | str = Field(
        default="http://localhost:5173,http://127.0.0.1:5173",
    )
    log_level: str = Field(default="INFO")

    @field_validator("symbols", "cors_origins", mode="before")
    @classmethod
    def split_csv(cls, v: Any) -> list[str]:
        if isinstance(v, str):
            return [s.strip() for s in v.split(",") if s.strip()]
        if isinstance(v, list):
            return [str(s).strip() for s in v if str(s).strip()]
        return []

    @field_validator("symbols", mode="after")
    @classmethod
    def upper(cls, v: list[str]) -> list[str]:
        return [s.upper() for s in v]


def get_config(**overrides: Any) -> ApiConfig:
    return ApiConfig(**overrides)
