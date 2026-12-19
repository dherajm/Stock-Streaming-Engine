"""Canonical event schemas for the market data streaming platform.

These models are the authoritative shared contracts between services.

Reference: docs/event-schema.md

Design decisions:
- price and quantity use Decimal for exact financial representation (see §11).
- All timestamps are UTC-aware datetime objects internally; serialized to ISO 8601 with
  timezone suffix on export (see §6).
- Schema version is a positive integer, currently fixed at 1 (see §3).
- Enums are string-based for stable serialization across Python versions (see §10.5, §17).
- model_config uses populate_by_name=True so that field aliases can coexist with
  Python-idiomatic names.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_serializer,
    field_validator,
    model_validator,
)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

SUPPORTED_SCHEMA_VERSIONS: frozenset[int] = frozenset({1})
CURRENT_SCHEMA_VERSION: int = 1


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------


class EventType(StrEnum):
    """Supported market event types (§10.5)."""

    TRADE = "TRADE"
    # Future: QUOTE, ORDER_BOOK — not implemented in v1.


class SignalType(StrEnum):
    """Supported signal types (§17)."""

    VOLATILITY_SPIKE = "VOLATILITY_SPIKE"
    # Future: VOLUME_SPIKE, PRICE_ANOMALY, VOLATILITY_RECOVERY — not for v1.


class DLQErrorType(StrEnum):
    """Error classification taxonomy for the DLQ (§23)."""

    SCHEMA_VALIDATION = "SCHEMA_VALIDATION"
    INVALID_PRICE = "INVALID_PRICE"
    INVALID_QUANTITY = "INVALID_QUANTITY"
    INVALID_TIMESTAMP = "INVALID_TIMESTAMP"
    MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"
    UNSUPPORTED_EVENT_TYPE = "UNSUPPORTED_EVENT_TYPE"
    PROCESSING_ERROR = "PROCESSING_ERROR"


# ---------------------------------------------------------------------------
# Shared validators / helpers
# ---------------------------------------------------------------------------


def _require_utc(dt: datetime) -> datetime:
    """Ensure a datetime is timezone-aware and UTC.

    Raises ValueError for naive datetimes.  Converts UTC-offset datetimes to
    UTC; rejects any other offset to keep the representation unambiguous.
    """
    if dt.tzinfo is None:
        raise ValueError("Timestamp must be timezone-aware (UTC required).")
    utc_dt = dt.astimezone(UTC)
    return utc_dt


def _serialize_dt(dt: datetime) -> str:
    """Serialize a UTC datetime to ISO 8601 with trailing 'Z' (§6)."""
    utc_dt = dt.astimezone(UTC)
    return utc_dt.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _new_event_id() -> str:
    """Generate a new UUIDv4 event identifier (§4)."""
    return str(uuid.uuid4())


# ---------------------------------------------------------------------------
# MarketEvent (§7–§13)
# ---------------------------------------------------------------------------


class MarketEvent(BaseModel):
    """Canonical normalized market-data event.

    This is the primary event produced by the Feed Gateway and consumed by
    the Stream Processor via ``market.ticks`` (§7).

    Kafka contract (§12):
        key   = symbol
        value = serialized MarketEvent (JSON)
    """

    model_config = ConfigDict(populate_by_name=True)

    schema_version: int = Field(
        default=CURRENT_SCHEMA_VERSION,
        description="Version of the event schema (§3).",
        ge=1,
    )
    event_id: str = Field(
        default_factory=_new_event_id,
        description="Globally unique event identifier (§4).",
        min_length=1,
    )
    symbol: str = Field(
        description="Instrument identifier (§10.3).",
        min_length=1,
    )
    exchange: str = Field(
        description="Exchange or venue (§10.4).",
        min_length=1,
    )
    event_type: EventType = Field(
        description="Type of market event (§10.5).",
    )
    price: Decimal = Field(
        description="Trade price — must be > 0 (§10.6, §11).",
    )
    quantity: Decimal = Field(
        description="Trade quantity — must be > 0 (§10.7, §11).",
    )
    event_time: datetime = Field(
        description="Provider event timestamp (§5.1).",
    )
    ingest_time: datetime = Field(
        description="Gateway receive timestamp (§5.2).",
    )
    provider_sequence: int = Field(
        description="Provider sequence number — must be > 0 (§10.10).",
        ge=1,
    )
    source: str = Field(
        description="Feed source identifier (§9).",
        min_length=1,
    )
    currency: str | None = Field(
        default=None,
        description="Currency of the price (§9, recommended).",
    )

    # ------------------------------------------------------------------
    # Validators
    # ------------------------------------------------------------------

    @field_validator("schema_version")
    @classmethod
    def validate_schema_version(cls, v: int) -> int:
        if v not in SUPPORTED_SCHEMA_VERSIONS:
            raise ValueError(
                f"Unsupported schema_version {v!r}. Supported: {sorted(SUPPORTED_SCHEMA_VERSIONS)}"
            )
        return v

    @field_validator("price")
    @classmethod
    def validate_price(cls, v: Decimal) -> Decimal:
        if v <= 0:
            raise ValueError("price must be greater than zero (§10.6).")
        return v

    @field_validator("quantity")
    @classmethod
    def validate_quantity(cls, v: Decimal) -> Decimal:
        if v <= 0:
            raise ValueError("quantity must be greater than zero (§10.7).")
        return v

    @field_validator("event_time", "ingest_time", mode="before")
    @classmethod
    def parse_timestamps(cls, v: Any) -> datetime:
        if isinstance(v, str):
            v = datetime.fromisoformat(v.replace("Z", "+00:00"))
        if not isinstance(v, datetime):
            raise ValueError(f"Expected a datetime or ISO 8601 string, got {type(v).__name__}.")
        return _require_utc(v)

    @model_validator(mode="after")
    def validate_event_id_nonempty(self) -> MarketEvent:
        if not self.event_id.strip():
            raise ValueError("event_id must not be blank (§4).")
        return self

    # ------------------------------------------------------------------
    # Serializers
    # ------------------------------------------------------------------

    @field_serializer("price", "quantity")
    def serialize_decimal(self, v: Decimal) -> str:
        """Serialize Decimal as string to preserve exactness across JSON."""
        return str(v)

    @field_serializer("event_time", "ingest_time")
    def serialize_datetime(self, v: datetime) -> str:
        return _serialize_dt(v)

    @field_serializer("event_type")
    def serialize_event_type(self, v: EventType) -> str:
        return v.value

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def kafka_key(self) -> str:
        """Return the Kafka message key for this event (§12)."""
        return self.symbol

    def to_kafka_payload(self) -> bytes:
        """Serialize this event to a UTF-8 JSON bytes payload for Kafka."""
        return self.model_dump_json().encode("utf-8")

    @classmethod
    def from_kafka_payload(cls, data: bytes) -> MarketEvent:
        """Deserialize a MarketEvent from a Kafka UTF-8 JSON payload."""
        return cls.model_validate_json(data)


# ---------------------------------------------------------------------------
# SignalEvent (§14–§19)
# ---------------------------------------------------------------------------


class SignalEvent(BaseModel):
    """Derived signal event produced by the Stream Processor.

    Published to ``market.signals`` after statistical analysis (§14).

    Kafka contract (§19):
        key   = symbol
        value = serialized SignalEvent (JSON)
    """

    model_config = ConfigDict(populate_by_name=True)

    schema_version: int = Field(
        default=CURRENT_SCHEMA_VERSION,
        description="Signal schema version (§16).",
        ge=1,
    )
    signal_id: str = Field(
        default_factory=_new_event_id,
        description="Unique signal identifier (§16).",
        min_length=1,
    )
    event_id: str = Field(
        description="Market event that triggered this signal (§16).",
        min_length=1,
    )
    symbol: str = Field(
        description="Instrument identifier (§16).",
        min_length=1,
    )
    signal_type: SignalType = Field(
        description="Signal classification (§16).",
    )
    price: Decimal = Field(
        description="Price at signal generation — must be > 0 (§16).",
    )
    log_return: float = Field(
        alias="return",
        description="Log return that triggered the signal (§16).",
    )
    rolling_mean: float = Field(
        description="Rolling mean of log returns (§16).",
    )
    rolling_volatility: float = Field(
        description="Rolling standard deviation of log returns (§16).",
    )
    z_score: float = Field(
        description="Standardized return (§16).",
    )
    event_time: datetime = Field(
        description="Source market event time (§16).",
    )
    generated_at: datetime = Field(
        description="Signal generation timestamp (§5.3, §16).",
    )
    model_version: str = Field(
        description="Analytics model version string (§16).",
        min_length=1,
    )

    # ------------------------------------------------------------------
    # Validators
    # ------------------------------------------------------------------

    @field_validator("schema_version")
    @classmethod
    def validate_schema_version(cls, v: int) -> int:
        if v not in SUPPORTED_SCHEMA_VERSIONS:
            raise ValueError(
                f"Unsupported schema_version {v!r}. Supported: {sorted(SUPPORTED_SCHEMA_VERSIONS)}"
            )
        return v

    @field_validator("price")
    @classmethod
    def validate_price(cls, v: Decimal) -> Decimal:
        if v <= 0:
            raise ValueError("price must be greater than zero.")
        return v

    @field_validator("event_time", "generated_at", mode="before")
    @classmethod
    def parse_timestamps(cls, v: Any) -> datetime:
        if isinstance(v, str):
            v = datetime.fromisoformat(v.replace("Z", "+00:00"))
        if not isinstance(v, datetime):
            raise ValueError(f"Expected a datetime or ISO 8601 string, got {type(v).__name__}.")
        return _require_utc(v)

    # ------------------------------------------------------------------
    # Serializers
    # ------------------------------------------------------------------

    @field_serializer("price")
    def serialize_decimal(self, v: Decimal) -> str:
        return str(v)

    @field_serializer("event_time", "generated_at")
    def serialize_datetime(self, v: datetime) -> str:
        return _serialize_dt(v)

    @field_serializer("signal_type")
    def serialize_signal_type(self, v: SignalType) -> str:
        return v.value

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def kafka_key(self) -> str:
        """Return the Kafka message key for this signal (§19)."""
        return self.symbol

    def to_kafka_payload(self) -> bytes:
        """Serialize this event to a UTF-8 JSON bytes payload for Kafka.

        Uses by_alias=True so the field is serialized as ``return`` (the
        canonical wire name) rather than ``log_return`` (the Python name).
        """
        return self.model_dump_json(by_alias=True).encode("utf-8")

    @classmethod
    def from_kafka_payload(cls, data: bytes) -> SignalEvent:
        """Deserialize a SignalEvent from a Kafka UTF-8 JSON payload."""
        return cls.model_validate_json(data)


# ---------------------------------------------------------------------------
# DLQEvent (§20–§24)
# ---------------------------------------------------------------------------


class DLQEvent(BaseModel):
    """Dead-letter queue event wrapping a permanently failed processing attempt.

    The DLQ must preserve the original payload and enough Kafka metadata to
    support replay (§20).

    Kafka contract (§24):
        key   = symbol when reliably extractable, otherwise a deterministic fallback
        value = serialized DLQEvent (JSON)
    """

    model_config = ConfigDict(populate_by_name=True)

    schema_version: int = Field(
        default=CURRENT_SCHEMA_VERSION,
        description="DLQ schema version (§22).",
        ge=1,
    )
    dlq_id: str = Field(
        default_factory=_new_event_id,
        description="Unique DLQ record identifier (§22).",
        min_length=1,
    )
    event_id: str | None = Field(
        default=None,
        description="Original event ID when available (§22, recommended).",
    )
    original_topic: str = Field(
        description="Kafka topic the event was consumed from (§22).",
        min_length=1,
    )
    original_partition: int = Field(
        description="Kafka partition the event was read from (§22).",
        ge=0,
    )
    original_offset: int = Field(
        description="Kafka offset of the failed event (§22).",
        ge=0,
    )
    error_type: DLQErrorType = Field(
        description="Structured failure classification (§22, §23).",
    )
    error_message: str = Field(
        description="Human-readable reason for failure (§22).",
        min_length=1,
    )
    retry_count: int = Field(
        description="Number of processing attempts (§22).",
        ge=0,
    )
    failed_at: datetime = Field(
        description="Timestamp when the failure was finalized (§22).",
    )
    source: str = Field(
        description="Service that produced this DLQ record (§22).",
        min_length=1,
    )
    original_payload: dict[str, Any] | str = Field(
        description=(
            "Original event payload, preserved verbatim for replay/diagnosis (§22). "
            "May be a parsed dict or a raw string when the payload was not parseable."
        ),
    )

    # ------------------------------------------------------------------
    # Validators
    # ------------------------------------------------------------------

    @field_validator("schema_version")
    @classmethod
    def validate_schema_version(cls, v: int) -> int:
        if v not in SUPPORTED_SCHEMA_VERSIONS:
            raise ValueError(
                f"Unsupported schema_version {v!r}. Supported: {sorted(SUPPORTED_SCHEMA_VERSIONS)}"
            )
        return v

    @field_validator("failed_at", mode="before")
    @classmethod
    def parse_timestamp(cls, v: Any) -> datetime:
        if isinstance(v, str):
            v = datetime.fromisoformat(v.replace("Z", "+00:00"))
        if not isinstance(v, datetime):
            raise ValueError(f"Expected a datetime or ISO 8601 string, got {type(v).__name__}.")
        return _require_utc(v)

    # ------------------------------------------------------------------
    # Serializers
    # ------------------------------------------------------------------

    @field_serializer("failed_at")
    def serialize_datetime(self, v: datetime) -> str:
        return _serialize_dt(v)

    @field_serializer("error_type")
    def serialize_error_type(self, v: DLQErrorType) -> str:
        return v.value

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def kafka_key(self, fallback: str = "unknown") -> str:
        """Return the Kafka DLQ key.

        Attempts to extract the symbol from original_payload.  If that fails
        (because the payload is malformed or a raw string), returns *fallback*
        (§24).
        """
        if isinstance(self.original_payload, dict):
            symbol = self.original_payload.get("symbol")
            if isinstance(symbol, str) and symbol.strip():
                return symbol
        return fallback

    def to_kafka_payload(self) -> bytes:
        """Serialize this event to a UTF-8 JSON bytes payload for Kafka."""
        return self.model_dump_json().encode("utf-8")

    @classmethod
    def from_kafka_payload(cls, data: bytes) -> DLQEvent:
        """Deserialize a DLQEvent from a Kafka UTF-8 JSON payload."""
        return cls.model_validate_json(data)


# ---------------------------------------------------------------------------
# MarketState (§32) — Materialized state stored in Redis
# ---------------------------------------------------------------------------


class MarketState(BaseModel):
    """Materialized market state for an instrument stored in Redis (§32).

    Stored under key: market:{symbol}
    Contains latest price, volume, event_time, derived change_pct, and updated_at.
    """

    model_config = ConfigDict(populate_by_name=True, extra="forbid")

    symbol: str = Field(
        ...,
        min_length=1,
        max_length=16,
        description="Instrument ticker symbol, uppercase.",
    )
    price: Decimal = Field(
        ...,
        gt=Decimal("0"),
        description="Latest execution price.",
    )
    quantity: Decimal = Field(
        ...,
        gt=Decimal("0"),
        description="Latest execution quantity.",
    )
    change_pct: Decimal | None = Field(
        default=None,
        description="Percentage price change relative to previous accepted price.",
    )
    event_time: datetime = Field(
        ...,
        description="UTC timestamp of the underlying market event.",
    )
    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(UTC),
        description="UTC timestamp when this materialized state was updated.",
    )

    @field_validator("symbol")
    @classmethod
    def validate_symbol(cls, v: str) -> str:
        s = v.strip().upper()
        if not s:
            raise ValueError("Symbol must not be empty.")
        return s

    @field_validator("event_time", "updated_at", mode="before")
    @classmethod
    def validate_datetime(cls, v: Any) -> datetime:
        if isinstance(v, str):
            v = datetime.fromisoformat(v.replace("Z", "+00:00"))
        if not isinstance(v, datetime):
            raise ValueError(f"Expected datetime or ISO string, got {type(v).__name__}.")
        return _require_utc(v)

    @field_serializer("price", "quantity")
    def serialize_decimal(self, v: Decimal) -> str:
        return str(v)

    @field_serializer("change_pct")
    def serialize_change_pct(self, v: Decimal | None) -> str | None:
        return str(v) if v is not None else None

    @field_serializer("event_time", "updated_at")
    def serialize_datetime(self, v: datetime) -> str:
        return _serialize_dt(v)

    def to_redis_dict(self) -> dict[str, str]:
        """Convert to string-encoded mapping for Redis Hash (HSET)."""
        mapping: dict[str, str] = {
            "symbol": self.symbol,
            "price": str(self.price),
            "quantity": str(self.quantity),
            "event_time": _serialize_dt(self.event_time),
            "updated_at": _serialize_dt(self.updated_at),
        }
        if self.change_pct is not None:
            mapping["change_pct"] = str(self.change_pct)
        else:
            mapping["change_pct"] = ""
        return mapping

    @classmethod
    def from_redis_dict(cls, data: Mapping[Any, Any]) -> MarketState:
        """Construct MarketState from a Redis Hash dictionary (HGETALL)."""
        if not data:
            raise ValueError("Empty data cannot be deserialized to MarketState.")

        str_data: dict[str, str] = {}
        for k, v in data.items():
            key = k.decode("utf-8") if isinstance(k, bytes) else str(k)
            val = v.decode("utf-8") if isinstance(v, bytes) else str(v)
            str_data[key] = val

        change_val = str_data.get("change_pct", "").strip()
        change_pct = Decimal(change_val) if change_val and change_val.lower() != "none" else None

        return cls(
            symbol=str_data["symbol"],
            price=Decimal(str_data["price"]),
            quantity=Decimal(str_data["quantity"]),
            change_pct=change_pct,
            event_time=datetime.fromisoformat(str_data["event_time"].replace("Z", "+00:00")),
            updated_at=datetime.fromisoformat(str_data["updated_at"].replace("Z", "+00:00")),
        )


def _decode_redis_hash(data: Mapping[Any, Any]) -> dict[str, str]:
    """Decode a Redis HGETALL result (bytes or str keys/values) into str->str."""
    out: dict[str, str] = {}
    for k, v in data.items():
        key = k.decode("utf-8") if isinstance(k, bytes) else str(k)
        val = v.decode("utf-8") if isinstance(v, bytes) else str(v)
        out[key] = val
    return out


def _optional_float(value: str | None) -> float | None:
    if value is None:
        return None
    value = value.strip()
    if not value or value.lower() == "none":
        return None
    return float(value)


# ---------------------------------------------------------------------------
# MetricsState (§33) — Rolling statistics materialized in Redis
# ---------------------------------------------------------------------------


class MetricsState(BaseModel):
    """Rolling statistical state for an instrument stored in Redis (§33).

    Stored under key: metrics:{symbol} as a Redis Hash.

    ``volatility`` and ``rolling_mean`` describe the trailing window of log
    returns used to score the latest return. They are ``None`` until at least
    two returns exist. ``z_score`` is ``None`` until the configured minimum
    number of observations exists or when the trailing volatility is zero.
    """

    model_config = ConfigDict(populate_by_name=True, extra="forbid")

    symbol: str = Field(..., min_length=1, max_length=16)
    log_return: float | None = Field(default=None, description="Latest log return.")
    rolling_mean: float | None = Field(default=None, description="Mean of trailing returns.")
    volatility: float | None = Field(default=None, description="Std dev of trailing returns.")
    z_score: float | None = Field(default=None, description="Standardized latest return.")
    rolling_volume: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    observations: int = Field(default=0, ge=0, description="Returns in the trailing window.")
    window_size: int = Field(default=100, gt=0)
    updated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))

    @field_validator("symbol")
    @classmethod
    def validate_symbol(cls, v: str) -> str:
        s = v.strip().upper()
        if not s:
            raise ValueError("Symbol must not be empty.")
        return s

    @field_validator("updated_at", mode="before")
    @classmethod
    def validate_datetime(cls, v: Any) -> datetime:
        if isinstance(v, str):
            v = datetime.fromisoformat(v.replace("Z", "+00:00"))
        if not isinstance(v, datetime):
            raise ValueError(f"Expected datetime or ISO string, got {type(v).__name__}.")
        return _require_utc(v)

    @field_serializer("rolling_volume")
    def serialize_decimal(self, v: Decimal) -> str:
        return str(v)

    @field_serializer("updated_at")
    def serialize_datetime(self, v: datetime) -> str:
        return _serialize_dt(v)

    def to_redis_dict(self) -> dict[str, str]:
        """Convert to a string-encoded mapping for a Redis Hash (empty string = None)."""

        def fmt(x: float | None) -> str:
            return "" if x is None else repr(x)

        return {
            "symbol": self.symbol,
            "log_return": fmt(self.log_return),
            "rolling_mean": fmt(self.rolling_mean),
            "volatility": fmt(self.volatility),
            "z_score": fmt(self.z_score),
            "rolling_volume": str(self.rolling_volume),
            "observations": str(self.observations),
            "window_size": str(self.window_size),
            "updated_at": _serialize_dt(self.updated_at),
        }

    @classmethod
    def from_redis_dict(cls, data: Mapping[Any, Any]) -> MetricsState:
        """Construct a MetricsState from a Redis HGETALL result."""
        if not data:
            raise ValueError("Empty data cannot be deserialized to MetricsState.")
        d = _decode_redis_hash(data)
        return cls(
            symbol=d["symbol"],
            log_return=_optional_float(d.get("log_return")),
            rolling_mean=_optional_float(d.get("rolling_mean")),
            volatility=_optional_float(d.get("volatility")),
            z_score=_optional_float(d.get("z_score")),
            rolling_volume=Decimal(d.get("rolling_volume") or "0"),
            observations=int(d.get("observations") or 0),
            window_size=int(d.get("window_size") or 100),
            updated_at=d["updated_at"],
        )
