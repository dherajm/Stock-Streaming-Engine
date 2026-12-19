"""Unit tests for the Feed Gateway service.

Tests cover:
- GatewayConfig parsing, defaults, env variable overrides, and validation
- Message normalization and canonical MarketEvent construction
- Validation failure handling and DLQErrorType classification
- Exponential backoff and jitter calculations
- Gateway metrics and error hook callbacks
- Kafka producer key and payload serialization
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import pytest
from pydantic import ValidationError

from services.feed_gateway.config import GatewayConfig, get_config
from services.feed_gateway.gateway import ConnectionState, FeedGateway
from services.feed_gateway.normalizer import (
    ValidationFailure,
    normalize_and_validate,
)
from services.feed_gateway.producer import GatewayKafkaProducer
from shared.models import DLQErrorType, EventType

# ===========================================================================
# Configuration Tests
# ===========================================================================


class TestGatewayConfig:
    def test_default_configuration(self) -> None:
        cfg = GatewayConfig()
        assert cfg.ws_url == "ws://127.0.0.1:8765"
        assert cfg.kafka_bootstrap_servers == "localhost:9092"
        assert cfg.kafka_topic == "market.ticks"
        assert cfg.symbols == []
        assert cfg.reconnect_initial_delay == 0.5
        assert cfg.reconnect_max_delay == 30.0
        assert cfg.reconnect_backoff_factor == 2.0
        assert cfg.reconnect_jitter == 0.1
        assert cfg.client_id == "feed-gateway"
        assert cfg.producer_acks == "1"
        assert cfg.log_level == "INFO"

    def test_symbols_parsing_from_string(self) -> None:
        cfg = GatewayConfig(symbols="AAPL, msft, nvda ")
        assert cfg.symbols == ["AAPL", "MSFT", "NVDA"]

    def test_symbols_parsing_from_list(self) -> None:
        cfg = GatewayConfig(symbols=["aapl", "tsla"])
        assert cfg.symbols == ["AAPL", "TSLA"]

    def test_environment_variable_override(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("GATEWAY_WS_URL", "ws://market-sim:9999")
        monkeypatch.setenv("GATEWAY_KAFKA_TOPIC", "custom.ticks")
        monkeypatch.setenv("GATEWAY_KAFKA_BOOTSTRAP_SERVERS", "kafka-broker:29092")
        monkeypatch.setenv("GATEWAY_SYMBOLS", "BTC,ETH")
        monkeypatch.setenv("GATEWAY_RECONNECT_INITIAL_DELAY", "1.5")

        cfg = get_config()
        assert cfg.ws_url == "ws://market-sim:9999"
        assert cfg.kafka_topic == "custom.ticks"
        assert cfg.kafka_bootstrap_servers == "kafka-broker:29092"
        assert cfg.symbols == ["BTC", "ETH"]
        assert cfg.reconnect_initial_delay == 1.5

    def test_invalid_max_delay_less_than_initial(self) -> None:
        with pytest.raises(ValidationError):
            GatewayConfig(reconnect_initial_delay=10.0, reconnect_max_delay=5.0)


# ===========================================================================
# Normalization & Validation Tests
# ===========================================================================


def _valid_raw_payload() -> dict[str, object]:
    return {
        "schema_version": 1,
        "event_id": "evt-12345",
        "symbol": "aapl",
        "exchange": "NASDAQ",
        "event_type": "TRADE",
        "price": "220.50",
        "quantity": "100",
        "event_time": "2026-09-04T05:00:00.000000Z",
        "provider_sequence": 42,
        "source": "simulator",
        "currency": "USD",
    }


class TestNormalizer:
    def test_valid_payload_dict(self) -> None:
        raw = _valid_raw_payload()
        event, failure = normalize_and_validate(raw)

        assert failure is None
        assert event is not None
        assert event.symbol == "AAPL"
        assert event.price == Decimal("220.50")
        assert event.quantity == Decimal("100")
        assert event.event_id == "evt-12345"
        assert event.provider_sequence == 42
        assert event.event_type == EventType.TRADE
        assert event.ingest_time.tzinfo == UTC

    def test_valid_payload_json_string(self) -> None:
        raw = json.dumps(_valid_raw_payload())
        event, failure = normalize_and_validate(raw)

        assert failure is None
        assert event is not None
        assert event.symbol == "AAPL"

    def test_valid_payload_bytes(self) -> None:
        raw = json.dumps(_valid_raw_payload()).encode("utf-8")
        event, failure = normalize_and_validate(raw)

        assert failure is None
        assert event is not None
        assert event.symbol == "AAPL"

    def test_ingest_time_assigned_by_gateway(self) -> None:
        raw = _valid_raw_payload()
        fixed_now = datetime(2026, 9, 4, 12, 0, 0, tzinfo=UTC)

        event, failure = normalize_and_validate(raw, ingest_time=fixed_now)
        assert failure is None
        assert event is not None
        assert event.ingest_time == fixed_now

    def test_missing_event_id_generated_automatically(self) -> None:
        raw = _valid_raw_payload()
        del raw["event_id"]

        event, failure = normalize_and_validate(raw)
        assert failure is None
        assert event is not None
        assert event.event_id is not None
        assert len(event.event_id) > 10

    def test_invalid_json_string(self) -> None:
        event, failure = normalize_and_validate("NOT VALID JSON {{{")
        assert event is None
        assert failure is not None
        assert failure.error_type == DLQErrorType.SCHEMA_VALIDATION
        assert "Invalid JSON" in failure.error_message

    def test_non_dict_json(self) -> None:
        event, failure = normalize_and_validate("[1, 2, 3]")
        assert event is None
        assert failure is not None
        assert failure.error_type == DLQErrorType.SCHEMA_VALIDATION
        assert "must be an object" in failure.error_message

    def test_negative_price_rejected(self) -> None:
        raw = _valid_raw_payload()
        raw["price"] = "-10.0"

        event, failure = normalize_and_validate(raw)
        assert event is None
        assert failure is not None
        assert failure.error_type == DLQErrorType.INVALID_PRICE

    def test_zero_price_rejected(self) -> None:
        raw = _valid_raw_payload()
        raw["price"] = "0"

        event, failure = normalize_and_validate(raw)
        assert event is None
        assert failure is not None
        assert failure.error_type == DLQErrorType.INVALID_PRICE

    def test_negative_quantity_rejected(self) -> None:
        raw = _valid_raw_payload()
        raw["quantity"] = "-5"

        event, failure = normalize_and_validate(raw)
        assert event is None
        assert failure is not None
        assert failure.error_type == DLQErrorType.INVALID_QUANTITY

    def test_missing_required_field_rejected(self) -> None:
        raw = _valid_raw_payload()
        del raw["symbol"]

        event, failure = normalize_and_validate(raw)
        assert event is None
        assert failure is not None
        assert failure.error_type == DLQErrorType.MISSING_REQUIRED_FIELD

    def test_unsupported_event_type_rejected(self) -> None:
        raw = _valid_raw_payload()
        raw["event_type"] = "UNSUPPORTED_TYPE"

        event, failure = normalize_and_validate(raw)
        assert event is None
        assert failure is not None
        assert failure.error_type == DLQErrorType.UNSUPPORTED_EVENT_TYPE

    def test_invalid_timestamp_rejected(self) -> None:
        raw = _valid_raw_payload()
        raw["event_time"] = "NOT_A_DATE"

        event, failure = normalize_and_validate(raw)
        assert event is None
        assert failure is not None
        assert failure.error_type == DLQErrorType.INVALID_TIMESTAMP

    def test_naive_timestamp_rejected(self) -> None:
        raw = _valid_raw_payload()
        raw["event_time"] = "2026-09-04T05:00:00"  # Missing Z or offset

        event, failure = normalize_and_validate(raw)
        assert event is None
        assert failure is not None
        assert failure.error_type == DLQErrorType.INVALID_TIMESTAMP


# ===========================================================================
# Backoff Calculation Tests
# ===========================================================================


class TestBackoffCalculation:
    def test_backoff_increases_exponentially(self) -> None:
        cfg = GatewayConfig(
            reconnect_initial_delay=1.0,
            reconnect_backoff_factor=2.0,
            reconnect_max_delay=30.0,
            reconnect_jitter=0.0,  # disable jitter for exact test
        )
        gw = FeedGateway(cfg)

        assert gw.calculate_backoff_delay(0) == 1.0
        assert gw.calculate_backoff_delay(1) == 2.0
        assert gw.calculate_backoff_delay(2) == 4.0
        assert gw.calculate_backoff_delay(3) == 8.0
        assert gw.calculate_backoff_delay(4) == 16.0

    def test_backoff_caps_at_max_delay(self) -> None:
        cfg = GatewayConfig(
            reconnect_initial_delay=1.0,
            reconnect_backoff_factor=2.0,
            reconnect_max_delay=10.0,
            reconnect_jitter=0.0,
        )
        gw = FeedGateway(cfg)

        assert gw.calculate_backoff_delay(5) == 10.0
        assert gw.calculate_backoff_delay(10) == 10.0

    def test_jitter_within_expected_bounds(self) -> None:
        cfg = GatewayConfig(
            reconnect_initial_delay=2.0,
            reconnect_backoff_factor=1.0,
            reconnect_max_delay=10.0,
            reconnect_jitter=0.2,  # +/- 20%
        )
        gw = FeedGateway(cfg)

        for _ in range(20):
            delay = gw.calculate_backoff_delay(0)
            assert 1.6 <= delay <= 2.4


# ===========================================================================
# Gateway Processing & Error Hook Tests
# ===========================================================================


class TestGatewayProcessing:
    @pytest.mark.asyncio
    async def test_handle_message_valid(self) -> None:
        cfg = GatewayConfig()
        producer_mock = MagicMock(spec=GatewayKafkaProducer)
        producer_mock.send = AsyncMock()

        gw = FeedGateway(cfg, producer=producer_mock)
        raw = json.dumps(_valid_raw_payload())

        await gw._handle_message(raw)

        assert gw.metrics.messages_received == 1
        assert gw.metrics.events_published == 1
        assert gw.metrics.validation_errors == 0
        producer_mock.send.assert_called_once()

    @pytest.mark.asyncio
    async def test_handle_message_invalid_invokes_hook(self) -> None:
        cfg = GatewayConfig()
        producer_mock = MagicMock(spec=GatewayKafkaProducer)
        producer_mock.send = AsyncMock()

        captured_failures: list[ValidationFailure] = []

        def _on_failure(f: ValidationFailure) -> None:
            captured_failures.append(f)

        gw = FeedGateway(cfg, producer=producer_mock, on_validation_failure=_on_failure)
        raw_dict = _valid_raw_payload()
        raw_dict["price"] = "-50.0"
        bad_payload = json.dumps(raw_dict)

        await gw._handle_message(bad_payload)

        assert gw.metrics.messages_received == 1
        assert gw.metrics.events_published == 0
        assert gw.metrics.validation_errors == 1
        producer_mock.send.assert_not_called()

        assert len(captured_failures) == 1
        assert captured_failures[0].error_type == DLQErrorType.INVALID_PRICE

    def test_lifecycle_initial_state(self) -> None:
        cfg = GatewayConfig()
        gw = FeedGateway(cfg)
        assert gw.state == ConnectionState.DISCONNECTED
        assert gw.metrics.connection_state == ConnectionState.DISCONNECTED

    def test_lifecycle_connecting_state(self) -> None:
        cfg = GatewayConfig()
        gw = FeedGateway(cfg)
        gw._set_state(ConnectionState.CONNECTING)
        assert gw.state == ConnectionState.CONNECTING
        assert gw.metrics.connection_state == ConnectionState.CONNECTING

    def test_lifecycle_connected_state(self) -> None:
        cfg = GatewayConfig()
        gw = FeedGateway(cfg)
        gw._set_state(ConnectionState.CONNECTED)
        assert gw.state == ConnectionState.CONNECTED


# ===========================================================================
# DLQ routing (Stage 9)
# ===========================================================================


class TestGatewayDLQ:
    @pytest.mark.asyncio
    async def test_invalid_message_published_to_dlq(self) -> None:
        from shared.models import DLQEvent

        producer_mock = MagicMock(spec=GatewayKafkaProducer)
        producer_mock.send = AsyncMock()
        producer_mock.send_dlq = AsyncMock()
        gw = FeedGateway(GatewayConfig(), producer=producer_mock)

        raw = _valid_raw_payload()
        raw["quantity"] = "-1"
        raw["event_id"] = "evt-bad"
        await gw._handle_message(json.dumps(raw))

        producer_mock.send.assert_not_called()
        producer_mock.send_dlq.assert_awaited_once()
        dlq: DLQEvent = producer_mock.send_dlq.call_args[0][0]
        assert dlq.error_type == DLQErrorType.INVALID_QUANTITY
        assert dlq.source == "feed-gateway"
        assert dlq.original_topic == "feed.websocket"
        assert dlq.event_id == "evt-bad"
        assert isinstance(dlq.original_payload, dict)
        assert dlq.kafka_key() == raw["symbol"]
        assert gw.metrics.dlq_events == 1

    @pytest.mark.asyncio
    async def test_unparseable_message_preserved_as_string(self) -> None:
        producer_mock = MagicMock(spec=GatewayKafkaProducer)
        producer_mock.send_dlq = AsyncMock()
        gw = FeedGateway(GatewayConfig(), producer=producer_mock)

        await gw._handle_message("{{{ corrupt")
        dlq = producer_mock.send_dlq.call_args[0][0]
        assert dlq.original_payload == "{{{ corrupt"
        assert dlq.error_type == DLQErrorType.SCHEMA_VALIDATION
        assert dlq.event_id is None

    @pytest.mark.asyncio
    async def test_dlq_failure_does_not_block_ingestion(self) -> None:
        producer_mock = MagicMock(spec=GatewayKafkaProducer)
        producer_mock.send = AsyncMock()
        producer_mock.send_dlq = AsyncMock(side_effect=ConnectionError("down"))
        gw = FeedGateway(GatewayConfig(), producer=producer_mock)

        await gw._handle_message("not json")
        await gw._handle_message(json.dumps(_valid_raw_payload()))

        assert gw.metrics.dlq_publish_errors == 1
        assert gw.metrics.events_published == 1

    @pytest.mark.asyncio
    async def test_dlq_can_be_disabled(self) -> None:
        producer_mock = MagicMock(spec=GatewayKafkaProducer)
        producer_mock.send_dlq = AsyncMock()
        gw = FeedGateway(GatewayConfig(dlq_enabled=False), producer=producer_mock)
        await gw._handle_message("not json")
        producer_mock.send_dlq.assert_not_called()
