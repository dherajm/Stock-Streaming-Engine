"""Configuration for the Feed Gateway service.

All settings can be provided via environment variables prefixed with ``GATEWAY_``
or loaded from a ``.env`` file.
"""

from __future__ import annotations

from typing import Any

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class GatewayConfig(BaseSettings):
    """Configuration settings for the Feed Gateway service."""

    model_config = SettingsConfigDict(
        env_prefix="GATEWAY_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # -------------------------------------------------------------------
    # Upstream WebSocket connection
    # -------------------------------------------------------------------
    ws_url: str = Field(
        default="ws://127.0.0.1:8765",
        description="Upstream WebSocket feed URL.",
    )
    symbols: list[str] | str = Field(
        default_factory=list,
        description="List of symbols to subscribe to. If empty, receives all symbols.",
    )
    ping_interval: float = Field(
        default=20.0,
        gt=0,
        description="WebSocket ping interval in seconds.",
    )
    ping_timeout: float = Field(
        default=10.0,
        gt=0,
        description="WebSocket ping timeout in seconds.",
    )

    # -------------------------------------------------------------------
    # Reconnect & backoff settings
    # -------------------------------------------------------------------
    reconnect_initial_delay: float = Field(
        default=0.5,
        gt=0,
        description="Initial delay before reconnect attempt in seconds.",
    )
    reconnect_max_delay: float = Field(
        default=30.0,
        gt=0,
        description="Maximum delay between reconnect attempts in seconds.",
    )
    reconnect_backoff_factor: float = Field(
        default=2.0,
        ge=1.0,
        description="Multiplicative backoff factor on subsequent connection failures.",
    )
    reconnect_jitter: float = Field(
        default=0.1,
        ge=0.0,
        le=1.0,
        description="Random jitter fraction (0.0 to 1.0) applied to reconnect delay.",
    )

    # -------------------------------------------------------------------
    # Kafka Producer settings
    # -------------------------------------------------------------------
    kafka_bootstrap_servers: str = Field(
        default="localhost:9092",
        description="Kafka bootstrap servers connection string.",
    )
    kafka_topic: str = Field(
        default="market.ticks",
        description="Destination Kafka topic for validated market ticks.",
    )
    dlq_topic: str = Field(
        default="market.dlq",
        description="Kafka topic for messages that fail validation (Stage 9).",
    )
    dlq_enabled: bool = Field(
        default=True,
        description="Publish invalid messages to the DLQ instead of only dropping them.",
    )
    metrics_enabled: bool = Field(
        default=True,
        description="Expose Prometheus metrics over HTTP.",
    )
    metrics_port: int = Field(
        default=8002,
        gt=0,
        lt=65536,
        description="Port for the Prometheus metrics endpoint.",
    )
    client_id: str = Field(
        default="feed-gateway",
        description="Kafka producer client identifier.",
    )
    producer_acks: str = Field(
        default="1",
        description="Kafka producer ACKs setting ('0', '1', or 'all').",
    )

    # -------------------------------------------------------------------
    # Observability & logging
    # -------------------------------------------------------------------
    log_level: str = Field(
        default="INFO",
        description="Logging level (DEBUG, INFO, WARNING, ERROR).",
    )

    @field_validator("symbols", mode="before")
    @classmethod
    def parse_symbols(cls, v: Any) -> list[str]:
        if isinstance(v, str):
            parts = [s.strip().upper() for s in v.split(",") if s.strip()]
            return parts
        if isinstance(v, list):
            return [str(s).strip().upper() for s in v if str(s).strip()]
        return []

    @field_validator("reconnect_max_delay")
    @classmethod
    def validate_max_delay(cls, v: float, info: Any) -> float:
        initial = info.data.get("reconnect_initial_delay", 0.5)
        if v < initial:
            raise ValueError("reconnect_max_delay must be >= reconnect_initial_delay")
        return v


def get_config(**overrides: Any) -> GatewayConfig:
    """Return a GatewayConfig instance, applying any keyword overrides."""
    return GatewayConfig(**overrides)
