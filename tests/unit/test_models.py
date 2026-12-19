"""Unit tests for shared.models — canonical event contracts.

Tests cover §41 of docs/event-schema.md:

    valid MarketEvent
    invalid MarketEvent
    valid SignalEvent
    valid DLQEvent
    invalid numeric values
    missing required fields
    invalid timestamps
    unsupported schema versions
    serialization / deserialization round-trips
    Kafka helper methods
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError

from shared.models import (
    CURRENT_SCHEMA_VERSION,
    SUPPORTED_SCHEMA_VERSIONS,
    DLQErrorType,
    DLQEvent,
    EventType,
    MarketEvent,
    SignalEvent,
    SignalType,
    _serialize_dt,
)

# ---------------------------------------------------------------------------
# Deterministic test fixtures
# ---------------------------------------------------------------------------

EVENT_TIME = datetime(2026, 9, 4, 4, 25, 31, 123456, tzinfo=UTC)
INGEST_TIME = datetime(2026, 9, 4, 4, 25, 31, 126081, tzinfo=UTC)
GENERATED_AT = datetime(2026, 9, 4, 4, 25, 31, 124012, tzinfo=UTC)
FAILED_AT = datetime(2026, 9, 4, 4, 25, 31, 130000, tzinfo=UTC)

MARKET_EVENT_DATA: dict[str, Any] = {
    "schema_version": 1,
    "event_id": "550e8400-e29b-41d4-a716-446655440000",
    "symbol": "AAPL",
    "exchange": "NASDAQ",
    "event_type": "TRADE",
    "price": "228.42",
    "quantity": "100",
    "event_time": EVENT_TIME,
    "ingest_time": INGEST_TIME,
    "provider_sequence": 84219391,
    "source": "simulator",
    "currency": "USD",
}

SIGNAL_EVENT_DATA: dict[str, Any] = {
    "schema_version": 1,
    "signal_id": "signal-550e8400",
    "event_id": "550e8400-e29b-41d4-a716-446655440000",
    "symbol": "NVDA",
    "signal_type": "VOLATILITY_SPIKE",
    "price": "154.28",
    "return": 0.0214,
    "rolling_mean": 0.0003,
    "rolling_volatility": 0.0049,
    "z_score": 4.37,
    "event_time": EVENT_TIME,
    "generated_at": GENERATED_AT,
    "model_version": "volatility-v1",
}

DLQ_EVENT_DATA: dict[str, Any] = {
    "schema_version": 1,
    "dlq_id": "dlq-550e8400",
    "event_id": "550e8400-e29b-41d4-a716-446655440000",
    "original_topic": "market.ticks",
    "original_partition": 3,
    "original_offset": 183928,
    "error_type": "INVALID_PRICE",
    "error_message": "price must be greater than zero",
    "retry_count": 3,
    "failed_at": FAILED_AT,
    "source": "stream-processor",
    "original_payload": {"symbol": "AAPL", "price": -10},
}


# ===========================================================================
# Helper: _serialize_dt
# ===========================================================================


class TestSerializeDt:
    def test_utc_trailing_z(self) -> None:
        result = _serialize_dt(EVENT_TIME)
        assert result.endswith("Z"), f"Expected trailing Z, got: {result!r}"

    def test_no_plus_offset(self) -> None:
        result = _serialize_dt(EVENT_TIME)
        assert "+00:00" not in result

    def test_microsecond_precision(self) -> None:
        result = _serialize_dt(EVENT_TIME)
        assert result == "2026-09-04T04:25:31.123456Z"

    def test_non_utc_input_converted(self) -> None:
        # +05:30 offset datetime should be converted to UTC correctly.
        ist = timezone(timedelta(hours=5, minutes=30))
        dt_ist = datetime(2026, 9, 4, 9, 55, 31, 123456, tzinfo=ist)
        result = _serialize_dt(dt_ist)
        assert result == "2026-09-04T04:25:31.123456Z"


# ===========================================================================
# Constants
# ===========================================================================


class TestConstants:
    def test_current_schema_version(self) -> None:
        assert CURRENT_SCHEMA_VERSION == 1

    def test_supported_versions(self) -> None:
        assert 1 in SUPPORTED_SCHEMA_VERSIONS


# ===========================================================================
# MarketEvent — valid construction
# ===========================================================================


class TestMarketEventValid:
    def test_construct_from_dict(self) -> None:
        event = MarketEvent(**MARKET_EVENT_DATA)
        assert event.symbol == "AAPL"
        assert event.exchange == "NASDAQ"
        assert event.event_type == EventType.TRADE
        assert event.price == Decimal("228.42")
        assert event.quantity == Decimal("100")
        assert event.provider_sequence == 84219391
        assert event.source == "simulator"
        assert event.currency == "USD"

    def test_schema_version_defaults_to_current(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        del data["schema_version"]
        event = MarketEvent(**data)
        assert event.schema_version == CURRENT_SCHEMA_VERSION

    def test_event_id_auto_generated_when_absent(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        del data["event_id"]
        event = MarketEvent(**data)
        assert len(event.event_id) > 0

    def test_currency_optional(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        del data["currency"]
        event = MarketEvent(**data)
        assert event.currency is None

    def test_event_time_is_utc(self) -> None:
        event = MarketEvent(**MARKET_EVENT_DATA)
        assert event.event_time.tzinfo == UTC

    def test_ingest_time_is_utc(self) -> None:
        event = MarketEvent(**MARKET_EVENT_DATA)
        assert event.ingest_time.tzinfo == UTC

    def test_parse_iso8601_string_event_time(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["event_time"] = "2026-09-04T04:25:31.123456Z"
        event = MarketEvent(**data)
        assert event.event_time == EVENT_TIME

    def test_parse_iso8601_string_ingest_time(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["ingest_time"] = "2026-09-04T04:25:31.126081Z"
        event = MarketEvent(**data)
        assert event.ingest_time == INGEST_TIME

    def test_kafka_key_is_symbol(self) -> None:
        event = MarketEvent(**MARKET_EVENT_DATA)
        assert event.kafka_key() == "AAPL"

    def test_example_from_schema_doc(self) -> None:
        """Validate the exact example from docs/event-schema.md §42."""
        event = MarketEvent(
            schema_version=1,
            event_id="550e8400-e29b-41d4-a716-446655440000",
            symbol="AAPL",
            exchange="NASDAQ",
            event_type=EventType.TRADE,
            price=Decimal("228.42"),
            quantity=Decimal("100"),
            event_time=EVENT_TIME,
            ingest_time=INGEST_TIME,
            provider_sequence=84219391,
            source="simulator",
            currency="USD",
        )
        assert event.symbol == "AAPL"
        assert event.price == Decimal("228.42")


# ===========================================================================
# MarketEvent — invalid construction
# ===========================================================================


class TestMarketEventInvalid:
    def test_price_zero_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["price"] = "0"
        with pytest.raises(ValidationError, match="price must be greater than zero"):
            MarketEvent(**data)

    def test_price_negative_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["price"] = "-1"
        with pytest.raises(ValidationError, match="price must be greater than zero"):
            MarketEvent(**data)

    def test_quantity_zero_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["quantity"] = "0"
        with pytest.raises(ValidationError, match="quantity must be greater than zero"):
            MarketEvent(**data)

    def test_quantity_negative_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["quantity"] = "-50"
        with pytest.raises(ValidationError, match="quantity must be greater than zero"):
            MarketEvent(**data)

    def test_unsupported_schema_version_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["schema_version"] = 99
        with pytest.raises(ValidationError, match="Unsupported schema_version"):
            MarketEvent(**data)

    def test_schema_version_zero_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["schema_version"] = 0
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_missing_symbol_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        del data["symbol"]
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_empty_symbol_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["symbol"] = ""
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_missing_exchange_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        del data["exchange"]
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_empty_exchange_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["exchange"] = ""
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_missing_event_type_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        del data["event_type"]
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_invalid_event_type_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["event_type"] = "UNKNOWN_TYPE"
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_missing_price_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        del data["price"]
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_missing_quantity_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        del data["quantity"]
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_missing_event_time_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        del data["event_time"]
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_missing_ingest_time_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        del data["ingest_time"]
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_naive_event_time_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["event_time"] = datetime(2026, 9, 4, 4, 25, 31)  # no tzinfo
        with pytest.raises(ValidationError, match="timezone-aware"):
            MarketEvent(**data)

    def test_naive_ingest_time_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["ingest_time"] = datetime(2026, 9, 4, 4, 25, 31)  # no tzinfo
        with pytest.raises(ValidationError, match="timezone-aware"):
            MarketEvent(**data)

    def test_provider_sequence_zero_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["provider_sequence"] = 0
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_provider_sequence_negative_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["provider_sequence"] = -1
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_missing_source_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        del data["source"]
        with pytest.raises(ValidationError):
            MarketEvent(**data)

    def test_empty_source_rejected(self) -> None:
        data = dict(MARKET_EVENT_DATA)
        data["source"] = ""
        with pytest.raises(ValidationError):
            MarketEvent(**data)


# ===========================================================================
# MarketEvent — serialization / deserialization round-trip
# ===========================================================================


class TestMarketEventSerialization:
    def test_model_dump_json_and_reload(self) -> None:
        event = MarketEvent(**MARKET_EVENT_DATA)
        payload = event.to_kafka_payload()
        reloaded = MarketEvent.from_kafka_payload(payload)

        assert reloaded.event_id == event.event_id
        assert reloaded.symbol == event.symbol
        assert reloaded.price == event.price
        assert reloaded.quantity == event.quantity
        assert reloaded.event_time == event.event_time
        assert reloaded.ingest_time == event.ingest_time

    def test_event_time_serialized_with_z(self) -> None:
        event = MarketEvent(**MARKET_EVENT_DATA)
        data = json.loads(event.model_dump_json())
        assert data["event_time"].endswith("Z")

    def test_ingest_time_serialized_with_z(self) -> None:
        event = MarketEvent(**MARKET_EVENT_DATA)
        data = json.loads(event.model_dump_json())
        assert data["ingest_time"].endswith("Z")

    def test_price_serialized_as_string(self) -> None:
        event = MarketEvent(**MARKET_EVENT_DATA)
        data = json.loads(event.model_dump_json())
        assert isinstance(data["price"], str)

    def test_quantity_serialized_as_string(self) -> None:
        event = MarketEvent(**MARKET_EVENT_DATA)
        data = json.loads(event.model_dump_json())
        assert isinstance(data["quantity"], str)

    def test_event_type_serialized_as_string(self) -> None:
        event = MarketEvent(**MARKET_EVENT_DATA)
        data = json.loads(event.model_dump_json())
        assert data["event_type"] == "TRADE"

    def test_schema_version_in_payload(self) -> None:
        event = MarketEvent(**MARKET_EVENT_DATA)
        data = json.loads(event.model_dump_json())
        assert data["schema_version"] == 1

    def test_kafka_payload_is_bytes(self) -> None:
        event = MarketEvent(**MARKET_EVENT_DATA)
        assert isinstance(event.to_kafka_payload(), bytes)

    def test_string_iso8601_round_trip(self) -> None:
        """Construct from ISO 8601 strings (the wire format) and serialize back."""
        raw = {
            "schema_version": 1,
            "event_id": "550e8400-e29b-41d4-a716-446655440000",
            "symbol": "AAPL",
            "exchange": "NASDAQ",
            "event_type": "TRADE",
            "price": "228.42",
            "quantity": "100",
            "event_time": "2026-09-04T04:25:31.123456Z",
            "ingest_time": "2026-09-04T04:25:31.126081Z",
            "provider_sequence": 84219391,
            "source": "simulator",
            "currency": "USD",
        }
        event = MarketEvent(**raw)
        payload = event.to_kafka_payload()
        reloaded = MarketEvent.from_kafka_payload(payload)
        assert reloaded.event_time == EVENT_TIME
        assert reloaded.ingest_time == INGEST_TIME


# ===========================================================================
# SignalEvent — valid construction
# ===========================================================================


class TestSignalEventValid:
    def test_construct_from_dict(self) -> None:
        signal = SignalEvent(**SIGNAL_EVENT_DATA)
        assert signal.symbol == "NVDA"
        assert signal.signal_type == SignalType.VOLATILITY_SPIKE
        assert signal.price == Decimal("154.28")
        assert signal.log_return == pytest.approx(0.0214)
        assert signal.rolling_mean == pytest.approx(0.0003)
        assert signal.rolling_volatility == pytest.approx(0.0049)
        assert signal.z_score == pytest.approx(4.37)
        assert signal.model_version == "volatility-v1"

    def test_event_time_is_utc(self) -> None:
        signal = SignalEvent(**SIGNAL_EVENT_DATA)
        assert signal.event_time.tzinfo == UTC

    def test_generated_at_is_utc(self) -> None:
        signal = SignalEvent(**SIGNAL_EVENT_DATA)
        assert signal.generated_at.tzinfo == UTC

    def test_kafka_key_is_symbol(self) -> None:
        signal = SignalEvent(**SIGNAL_EVENT_DATA)
        assert signal.kafka_key() == "NVDA"

    def test_example_from_schema_doc(self) -> None:
        """Validate the exact example from docs/event-schema.md §43."""
        signal = SignalEvent(
            schema_version=1,
            signal_id="signal-550e8400",
            event_id="550e8400-e29b-41d4-a716-446655440000",
            symbol="NVDA",
            signal_type=SignalType.VOLATILITY_SPIKE,
            price=Decimal("154.28"),
            **{"return": 0.0214},
            rolling_mean=0.0003,
            rolling_volatility=0.0049,
            z_score=4.37,
            event_time=EVENT_TIME,
            generated_at=GENERATED_AT,
            model_version="volatility-v1",
        )
        assert signal.symbol == "NVDA"
        assert signal.price == Decimal("154.28")

    def test_signal_id_auto_generated(self) -> None:
        data = dict(SIGNAL_EVENT_DATA)
        del data["signal_id"]
        signal = SignalEvent(**data)
        assert len(signal.signal_id) > 0


# ===========================================================================
# SignalEvent — invalid construction
# ===========================================================================


class TestSignalEventInvalid:
    def test_price_zero_rejected(self) -> None:
        data = dict(SIGNAL_EVENT_DATA)
        data["price"] = "0"
        with pytest.raises(ValidationError, match="price must be greater than zero"):
            SignalEvent(**data)

    def test_price_negative_rejected(self) -> None:
        data = dict(SIGNAL_EVENT_DATA)
        data["price"] = "-1"
        with pytest.raises(ValidationError, match="price must be greater than zero"):
            SignalEvent(**data)

    def test_unsupported_schema_version_rejected(self) -> None:
        data = dict(SIGNAL_EVENT_DATA)
        data["schema_version"] = 99
        with pytest.raises(ValidationError, match="Unsupported schema_version"):
            SignalEvent(**data)

    def test_invalid_signal_type_rejected(self) -> None:
        data = dict(SIGNAL_EVENT_DATA)
        data["signal_type"] = "UNKNOWN"
        with pytest.raises(ValidationError):
            SignalEvent(**data)

    def test_naive_event_time_rejected(self) -> None:
        data = dict(SIGNAL_EVENT_DATA)
        data["event_time"] = datetime(2026, 9, 4, 4, 25, 31)
        with pytest.raises(ValidationError, match="timezone-aware"):
            SignalEvent(**data)

    def test_naive_generated_at_rejected(self) -> None:
        data = dict(SIGNAL_EVENT_DATA)
        data["generated_at"] = datetime(2026, 9, 4, 4, 25, 31)
        with pytest.raises(ValidationError, match="timezone-aware"):
            SignalEvent(**data)

    def test_missing_required_fields(self) -> None:
        for field in (
            "event_id",
            "symbol",
            "signal_type",
            "price",
            "event_time",
            "generated_at",
            "model_version",
        ):
            data = dict(SIGNAL_EVENT_DATA)
            del data[field]
            with pytest.raises(ValidationError, match=field if field != "return" else ""):
                SignalEvent(**data)


# ===========================================================================
# SignalEvent — serialization / deserialization round-trip
# ===========================================================================


class TestSignalEventSerialization:
    def test_kafka_round_trip(self) -> None:
        signal = SignalEvent(**SIGNAL_EVENT_DATA)
        payload = signal.to_kafka_payload()
        reloaded = SignalEvent.from_kafka_payload(payload)

        assert reloaded.signal_id == signal.signal_id
        assert reloaded.event_id == signal.event_id
        assert reloaded.symbol == signal.symbol
        assert reloaded.price == signal.price
        assert reloaded.log_return == pytest.approx(signal.log_return)
        assert reloaded.z_score == pytest.approx(signal.z_score)
        assert reloaded.event_time == signal.event_time
        assert reloaded.generated_at == signal.generated_at

    def test_wire_field_name_is_return(self) -> None:
        """The JSON wire format must use 'return', not 'log_return' (§16)."""
        signal = SignalEvent(**SIGNAL_EVENT_DATA)
        data = json.loads(signal.to_kafka_payload())
        assert "return" in data
        assert "log_return" not in data

    def test_price_serialized_as_string(self) -> None:
        signal = SignalEvent(**SIGNAL_EVENT_DATA)
        data = json.loads(signal.to_kafka_payload())
        assert isinstance(data["price"], str)

    def test_event_time_has_z_suffix(self) -> None:
        signal = SignalEvent(**SIGNAL_EVENT_DATA)
        data = json.loads(signal.to_kafka_payload())
        assert data["event_time"].endswith("Z")

    def test_generated_at_has_z_suffix(self) -> None:
        signal = SignalEvent(**SIGNAL_EVENT_DATA)
        data = json.loads(signal.to_kafka_payload())
        assert data["generated_at"].endswith("Z")


# ===========================================================================
# DLQEvent — valid construction
# ===========================================================================


class TestDLQEventValid:
    def test_construct_from_dict(self) -> None:
        dlq = DLQEvent(**DLQ_EVENT_DATA)
        assert dlq.original_topic == "market.ticks"
        assert dlq.original_partition == 3
        assert dlq.original_offset == 183928
        assert dlq.error_type == DLQErrorType.INVALID_PRICE
        assert dlq.error_message == "price must be greater than zero"
        assert dlq.retry_count == 3
        assert dlq.source == "stream-processor"

    def test_failed_at_is_utc(self) -> None:
        dlq = DLQEvent(**DLQ_EVENT_DATA)
        assert dlq.failed_at.tzinfo == UTC

    def test_event_id_optional(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        del data["event_id"]
        dlq = DLQEvent(**data)
        assert dlq.event_id is None

    def test_kafka_key_from_payload_symbol(self) -> None:
        dlq = DLQEvent(**DLQ_EVENT_DATA)
        assert dlq.kafka_key() == "AAPL"

    def test_kafka_key_fallback_when_no_symbol(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        data["original_payload"] = {"price": -10}  # no symbol
        dlq = DLQEvent(**data)
        assert dlq.kafka_key() == "unknown"

    def test_kafka_key_fallback_with_custom_default(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        data["original_payload"] = "raw-unparseable-string"
        dlq = DLQEvent(**data)
        assert dlq.kafka_key(fallback="__fallback__") == "__fallback__"

    def test_original_payload_can_be_string(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        data["original_payload"] = "not-valid-json"
        dlq = DLQEvent(**data)
        assert dlq.original_payload == "not-valid-json"

    def test_all_error_types_accepted(self) -> None:
        for error_type in DLQErrorType:
            data = dict(DLQ_EVENT_DATA)
            data["error_type"] = error_type.value
            dlq = DLQEvent(**data)
            assert dlq.error_type == error_type

    def test_dlq_id_auto_generated(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        del data["dlq_id"]
        dlq = DLQEvent(**data)
        assert len(dlq.dlq_id) > 0

    def test_retry_count_zero_accepted(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        data["retry_count"] = 0
        dlq = DLQEvent(**data)
        assert dlq.retry_count == 0

    def test_example_from_schema_doc(self) -> None:
        """Validate the exact example from docs/event-schema.md §44."""
        dlq = DLQEvent(
            schema_version=1,
            dlq_id="dlq-550e8400",
            event_id="550e8400-e29b-41d4-a716-446655440000",
            original_topic="market.ticks",
            original_partition=3,
            original_offset=183928,
            error_type=DLQErrorType.INVALID_PRICE,
            error_message="price must be greater than zero",
            retry_count=3,
            failed_at=FAILED_AT,
            source="stream-processor",
            original_payload={"symbol": "AAPL", "price": -10},
        )
        assert dlq.original_topic == "market.ticks"
        assert dlq.error_type == DLQErrorType.INVALID_PRICE


# ===========================================================================
# DLQEvent — invalid construction
# ===========================================================================


class TestDLQEventInvalid:
    def test_unsupported_schema_version_rejected(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        data["schema_version"] = 99
        with pytest.raises(ValidationError, match="Unsupported schema_version"):
            DLQEvent(**data)

    def test_invalid_error_type_rejected(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        data["error_type"] = "TOTALLY_MADE_UP"
        with pytest.raises(ValidationError):
            DLQEvent(**data)

    def test_negative_original_partition_rejected(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        data["original_partition"] = -1
        with pytest.raises(ValidationError):
            DLQEvent(**data)

    def test_negative_original_offset_rejected(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        data["original_offset"] = -1
        with pytest.raises(ValidationError):
            DLQEvent(**data)

    def test_negative_retry_count_rejected(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        data["retry_count"] = -1
        with pytest.raises(ValidationError):
            DLQEvent(**data)

    def test_missing_original_topic_rejected(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        del data["original_topic"]
        with pytest.raises(ValidationError):
            DLQEvent(**data)

    def test_empty_error_message_rejected(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        data["error_message"] = ""
        with pytest.raises(ValidationError):
            DLQEvent(**data)

    def test_naive_failed_at_rejected(self) -> None:
        data = dict(DLQ_EVENT_DATA)
        data["failed_at"] = datetime(2026, 9, 4, 4, 25, 31)
        with pytest.raises(ValidationError, match="timezone-aware"):
            DLQEvent(**data)


# ===========================================================================
# DLQEvent — serialization / deserialization round-trip
# ===========================================================================


class TestDLQEventSerialization:
    def test_kafka_round_trip(self) -> None:
        dlq = DLQEvent(**DLQ_EVENT_DATA)
        payload = dlq.to_kafka_payload()
        reloaded = DLQEvent.from_kafka_payload(payload)

        assert reloaded.dlq_id == dlq.dlq_id
        assert reloaded.event_id == dlq.event_id
        assert reloaded.original_topic == dlq.original_topic
        assert reloaded.original_partition == dlq.original_partition
        assert reloaded.original_offset == dlq.original_offset
        assert reloaded.error_type == dlq.error_type
        assert reloaded.retry_count == dlq.retry_count
        assert reloaded.failed_at == dlq.failed_at

    def test_failed_at_has_z_suffix(self) -> None:
        dlq = DLQEvent(**DLQ_EVENT_DATA)
        data = json.loads(dlq.to_kafka_payload())
        assert data["failed_at"].endswith("Z")

    def test_error_type_serialized_as_string(self) -> None:
        dlq = DLQEvent(**DLQ_EVENT_DATA)
        data = json.loads(dlq.to_kafka_payload())
        assert data["error_type"] == "INVALID_PRICE"

    def test_schema_version_in_payload(self) -> None:
        dlq = DLQEvent(**DLQ_EVENT_DATA)
        data = json.loads(dlq.to_kafka_payload())
        assert data["schema_version"] == 1


# ===========================================================================
# Enum completeness checks (§23, §10.5, §17)
# ===========================================================================


class TestEnums:
    def test_event_type_trade_exists(self) -> None:
        assert EventType.TRADE.value == "TRADE"

    def test_signal_type_volatility_spike_exists(self) -> None:
        assert SignalType.VOLATILITY_SPIKE.value == "VOLATILITY_SPIKE"

    def test_dlq_error_types(self) -> None:
        expected = {
            "SCHEMA_VALIDATION",
            "INVALID_PRICE",
            "INVALID_QUANTITY",
            "INVALID_TIMESTAMP",
            "MISSING_REQUIRED_FIELD",
            "UNSUPPORTED_EVENT_TYPE",
            "PROCESSING_ERROR",
        }
        actual = {e.value for e in DLQErrorType}
        assert expected == actual


# ===========================================================================
# Import check — models accessible from shared package root
# ===========================================================================


class TestPackageImports:
    def test_import_from_shared(self) -> None:
        from shared import DLQErrorType as DET  # noqa: F401
        from shared import DLQEvent as DE  # noqa: F401
        from shared import EventType as ET  # noqa: F401
        from shared import MarketEvent as ME  # noqa: F401
        from shared import SignalEvent as SE  # noqa: F401
        from shared import SignalType as ST  # noqa: F401

        assert ME is MarketEvent
        assert SE is SignalEvent
        assert DE is DLQEvent
        assert ET is EventType
        assert ST is SignalType
        assert DET is DLQErrorType
