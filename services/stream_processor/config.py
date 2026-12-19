"""Configuration for the Stream Processor service.

All settings can be provided via environment variables prefixed with ``PROCESSOR_``
or loaded from a ``.env`` file.
"""

from __future__ import annotations

import os
from typing import Any

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ProcessorConfig(BaseSettings):
    """Configuration settings for the Stream Processor service."""

    model_config = SettingsConfigDict(
        env_prefix="PROCESSOR_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    @model_validator(mode="before")
    @classmethod
    def check_env_fallbacks(cls, data: Any) -> Any:
        if isinstance(data, dict):
            # Accept the shared, un-prefixed names from .env.example as fallbacks.
            fallbacks = {
                "redis_url": "REDIS_URL",
                "kafka_bootstrap_servers": "KAFKA_BOOTSTRAP_SERVERS",
                "stat_window_size": "STAT_WINDOW_SIZE",
                "volatility_threshold": "VOLATILITY_THRESHOLD",
            }
            for field_name, env_name in fallbacks.items():
                prefixed = f"PROCESSOR_{field_name.upper()}"
                if field_name not in data and not os.getenv(prefixed):
                    env_val = os.getenv(env_name)
                    if env_val:
                        data[field_name] = env_val
        return data

    # -------------------------------------------------------------------
    # Kafka Consumer settings
    # -------------------------------------------------------------------
    kafka_bootstrap_servers: str = Field(
        default="localhost:9092",
        description="Kafka bootstrap servers connection string.",
    )
    kafka_topic: str = Field(
        default="market.ticks",
        description="Kafka topic to consume raw market events from.",
    )
    consumer_group: str = Field(
        default="market-processor",
        description="Kafka consumer group identifier.",
    )
    auto_offset_reset: str = Field(
        default="latest",
        description="Initial offset position ('earliest' or 'latest').",
    )
    enable_auto_commit: bool = Field(
        default=False,
        description="Whether to use auto-commit (False ensures at-least-once manual commits).",
    )
    commit_interval_records: int = Field(
        default=100,
        gt=0,
        description="Commit offsets after processing this number of records.",
    )
    commit_interval_seconds: float = Field(
        default=2.0,
        gt=0,
        description="Maximum seconds before committing offsets when records have been processed.",
    )
    max_poll_records: int = Field(
        default=500,
        gt=0,
        description="Maximum records returned per Kafka poll batch.",
    )

    signals_topic: str = Field(
        default="market.signals",
        description="Kafka topic for generated SignalEvents.",
    )
    dlq_topic: str = Field(
        default="market.dlq",
        description="Kafka topic for permanently failed events.",
    )
    kafka_publish_enabled: bool = Field(
        default=True,
        description="Publish signals and DLQ events to Kafka (disable only for isolated tests).",
    )

    # -------------------------------------------------------------------
    # Statistics & Signals (Stage 7/8)
    # -------------------------------------------------------------------
    stat_window_size: int = Field(
        default=100,
        ge=2,
        description="Number of trailing log returns in the rolling window.",
    )
    stat_min_observations: int = Field(
        default=30,
        ge=2,
        description="Trailing returns required before z-scores and signals are produced.",
    )
    volatility_threshold: float = Field(
        default=3.0,
        gt=0,
        description="abs(z_score) threshold for VOLATILITY_SPIKE signals.",
    )

    # -------------------------------------------------------------------
    # Retry / DLQ (Stage 9)
    # -------------------------------------------------------------------
    max_processing_attempts: int = Field(
        default=3,
        ge=1,
        description="Attempts for the processing step before routing to the DLQ.",
    )
    retry_backoff_seconds: float = Field(
        default=0.01,
        ge=0,
        description="Base backoff between processing attempts (doubles each retry).",
    )

    # -------------------------------------------------------------------
    # State & Duplicate Detection
    # -------------------------------------------------------------------
    duplicate_history_size: int = Field(
        default=10000,
        gt=0,
        description="Maximum recent event IDs retained per symbol for duplicate detection.",
    )

    # -------------------------------------------------------------------
    # Redis Materialized State
    # -------------------------------------------------------------------
    redis_url: str = Field(
        default="redis://localhost:6379/0",
        description="Redis connection URL.",
    )
    redis_enabled: bool = Field(
        default=True,
        description="Whether to materialize market state to Redis.",
    )

    redis_batch_writes: bool = Field(
        default=True,
        description=(
            "Coalesce Redis writes into one pipeline per Kafka poll batch (ADR-021). "
            "Flushed before offsets are committed. False writes each accepted "
            "event individually (~7x lower throughput, see docs/performance.md)."
        ),
    )

    # -------------------------------------------------------------------
    # Observability & Logging
    # -------------------------------------------------------------------
    metrics_enabled: bool = Field(
        default=True,
        description="Expose Prometheus metrics over HTTP.",
    )
    metrics_port: int = Field(
        default=8003,
        gt=0,
        lt=65536,
        description="Port for the Prometheus metrics endpoint.",
    )
    log_level: str = Field(
        default="INFO",
        description="Logging level (DEBUG, INFO, WARNING, ERROR).",
    )

    @field_validator("auto_offset_reset")
    @classmethod
    def validate_offset_reset(cls, v: str) -> str:
        lower = v.lower()
        if lower not in ("earliest", "latest", "none"):
            raise ValueError(
                f"auto_offset_reset must be 'earliest', 'latest', or 'none', got {v!r}"
            )
        return lower

    @model_validator(mode="after")
    def validate_window(self) -> ProcessorConfig:
        if self.stat_min_observations > self.stat_window_size:
            raise ValueError("stat_min_observations must not exceed stat_window_size")
        return self


def get_config(**overrides: Any) -> ProcessorConfig:
    """Return a ProcessorConfig instance with applied overrides."""
    return ProcessorConfig(**overrides)
