"""Simulator configuration.

All settings are read from environment variables (with sensible defaults) so
the simulator can be configured without code changes.

Reference: docs/implementation-plan.md §7
"""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Annotated, Any

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


class SimulatorConfig(BaseSettings):
    """Configuration for the market data simulator.

    Environment variable names match the field names uppercased, prefixed with
    ``SIMULATOR_`` (the default prefix defined below).  Example::

        SIMULATOR_HOST=0.0.0.0
        SIMULATOR_PORT=8765
        SIMULATOR_EVENTS_PER_SECOND=10
    """

    model_config = SettingsConfigDict(
        env_prefix="SIMULATOR_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # -------------------------------------------------------------------
    # Server
    # -------------------------------------------------------------------
    host: str = Field(default="0.0.0.0", description="WebSocket server bind address.")
    port: int = Field(default=8765, ge=1, le=65535, description="WebSocket server port.")

    # -------------------------------------------------------------------
    # Symbols
    # -------------------------------------------------------------------
    # NoDecode: accept the comma-separated form used in .env.example.
    symbols: Annotated[list[str], NoDecode] = Field(
        default=["AAPL", "MSFT", "NVDA", "GOOG", "AMZN", "TSLA", "META", "AMD"],
        description="List of instrument symbols to simulate.",
    )

    # -------------------------------------------------------------------
    # Event rate
    # -------------------------------------------------------------------
    events_per_second: float = Field(
        default=10.0,
        gt=0,
        description="Target event generation rate across all symbols.",
    )

    # -------------------------------------------------------------------
    # Price model
    # -------------------------------------------------------------------
    volatility: float = Field(
        default=0.001,
        gt=0,
        description="Base per-step price volatility (std of log return).",
    )

    # Initial prices per symbol.  Missing symbols fall back to default_initial_price.
    initial_prices: dict[str, Decimal] = Field(
        default={
            "AAPL": Decimal("228.42"),
            "MSFT": Decimal("415.30"),
            "NVDA": Decimal("875.50"),
            "GOOG": Decimal("178.90"),
            "AMZN": Decimal("195.20"),
            "TSLA": Decimal("245.00"),
            "META": Decimal("510.75"),
            "AMD": Decimal("155.40"),
        },
        description="Initial price per symbol (defaults if missing for a symbol).",
    )
    default_initial_price: Decimal = Field(
        default=Decimal("100.00"),
        description="Fallback initial price for symbols not in initial_prices.",
    )

    # -------------------------------------------------------------------
    # Quantity
    # -------------------------------------------------------------------
    quantity_min: Decimal = Field(
        default=Decimal("1"),
        gt=Decimal("0"),
        description="Minimum trade quantity.",
    )
    quantity_max: Decimal = Field(
        default=Decimal("1000"),
        description="Maximum trade quantity.",
    )

    # -------------------------------------------------------------------
    # Test scenario rates (fractions of generated events)
    # -------------------------------------------------------------------
    anomaly_rate: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="Fraction of events that simulate a volatility spike (large price move).",
    )
    duplicate_rate: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="Fraction of events that will be re-sent as duplicates.",
    )
    out_of_order_rate: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="Fraction of events generated with an artificially reduced sequence number.",
    )
    invalid_event_rate: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="Fraction of events that will be malformed (for DLQ testing).",
    )
    burst_size: int = Field(
        default=50,
        ge=1,
        description="Number of events sent in a single burst when burst mode is triggered.",
    )

    # -------------------------------------------------------------------
    # Reproducibility
    # -------------------------------------------------------------------
    random_seed: int | None = Field(
        default=None,
        description="Optional random seed for deterministic simulation.",
    )

    # -------------------------------------------------------------------
    # Observability
    # -------------------------------------------------------------------
    log_level: str = Field(default="INFO", description="Python logging level.")
    source: str = Field(
        default="simulator",
        description="Value to place in the MarketEvent.source field.",
    )
    exchange: str = Field(
        default="SIMEX",
        description="Value to place in the MarketEvent.exchange field.",
    )
    currency: str = Field(default="USD", description="Currency for all events.")

    # -------------------------------------------------------------------
    # Validators
    # -------------------------------------------------------------------

    @field_validator("symbols", mode="before")
    @classmethod
    def parse_symbols(cls, v: Any) -> list[str]:
        """Accept comma-separated string or a list."""
        if isinstance(v, str):
            text = v.strip()
            if text.startswith("["):
                v = json.loads(text)
            else:
                return [s.strip().upper() for s in text.split(",") if s.strip()]
        if isinstance(v, list):
            return [s.strip().upper() for s in v if isinstance(s, str) and s.strip()]
        raise ValueError(f"symbols must be a list or comma-separated string, got {type(v)}")

    @field_validator("quantity_max")
    @classmethod
    def quantity_max_gte_min(cls, v: Decimal, info: Any) -> Decimal:
        minimum = info.data.get("quantity_min", Decimal("1"))
        if v < minimum:
            raise ValueError(f"quantity_max ({v}) must be >= quantity_min ({minimum}).")
        return v


def get_config() -> SimulatorConfig:
    """Return a ``SimulatorConfig`` from the environment."""
    return SimulatorConfig()
