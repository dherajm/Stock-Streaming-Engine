"""Unit tests for the Stream Processor service.

Tests cover:
- ProcessorConfig defaults, environment variable overrides, and validation
- BoundedIdSet insertion, membership, capacity enforcement, and eviction
- StateStore first event, sequence progression, and latest/previous price tracking
- Independent per-symbol state isolation
- Duplicate event detection by event_id and provider_sequence
- Out-of-order sequence detection and state protection
- Single record parsing and error boundary handling
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError

from services.stream_processor.config import ProcessorConfig, get_config
from services.stream_processor.processor import StreamProcessor
from services.stream_processor.state import (
    BoundedIdSet,
    ProcessingStatus,
    StateStore,
)
from shared.models import EventType, MarketEvent

# ===========================================================================
# Helpers
# ===========================================================================


def _make_event(
    symbol: str = "AAPL",
    price: str = "220.00",
    quantity: str = "100",
    sequence: int = 1,
    event_id: str | None = None,
    event_time: datetime | None = None,
) -> MarketEvent:
    """Helper creating a valid canonical MarketEvent."""
    return MarketEvent(
        schema_version=1,
        event_id=event_id or f"evt-{symbol}-{sequence}",
        symbol=symbol,
        exchange="NASDAQ",
        event_type=EventType.TRADE,
        price=Decimal(price),
        quantity=Decimal(quantity),
        event_time=event_time or datetime(2026, 9, 4, 10, 0, 0, tzinfo=UTC),
        ingest_time=datetime(2026, 9, 4, 10, 0, 1, tzinfo=UTC),
        provider_sequence=sequence,
        source="simulator",
    )


# ===========================================================================
# Configuration Tests
# ===========================================================================


class TestProcessorConfig:
    def test_defaults(self) -> None:
        cfg = ProcessorConfig()
        assert cfg.kafka_bootstrap_servers == "localhost:9092"
        assert cfg.kafka_topic == "market.ticks"
        assert cfg.consumer_group == "market-processor"
        assert cfg.auto_offset_reset == "latest"
        assert cfg.enable_auto_commit is False
        assert cfg.commit_interval_records == 100
        assert cfg.commit_interval_seconds == 2.0
        assert cfg.duplicate_history_size == 10000
        assert cfg.log_level == "INFO"
        assert cfg.redis_batch_writes is True  # ADR-021

    def test_env_overrides(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("PROCESSOR_KAFKA_TOPIC", "custom.ticks")
        monkeypatch.setenv("PROCESSOR_CONSUMER_GROUP", "custom-group")
        monkeypatch.setenv("PROCESSOR_AUTO_OFFSET_RESET", "earliest")
        monkeypatch.setenv("PROCESSOR_DUPLICATE_HISTORY_SIZE", "500")

        cfg = get_config()
        assert cfg.kafka_topic == "custom.ticks"
        assert cfg.consumer_group == "custom-group"
        assert cfg.auto_offset_reset == "earliest"
        assert cfg.duplicate_history_size == 500

    def test_invalid_auto_offset_reset(self) -> None:
        with pytest.raises(ValidationError):
            ProcessorConfig(auto_offset_reset="invalid_policy")


# ===========================================================================
# BoundedIdSet Tests
# ===========================================================================


class TestBoundedIdSet:
    def test_add_and_contains(self) -> None:
        bset = BoundedIdSet(capacity=3)
        assert bset.add("id-1") is True
        assert bset.add("id-2") is True
        assert "id-1" in bset
        assert "id-2" in bset
        assert "id-3" not in bset
        assert len(bset) == 2

    def test_add_duplicate(self) -> None:
        bset = BoundedIdSet(capacity=3)
        assert bset.add("id-1") is True
        assert bset.add("id-1") is False
        assert len(bset) == 1

    def test_capacity_eviction_fifo(self) -> None:
        bset = BoundedIdSet(capacity=3)
        bset.add("id-1")
        bset.add("id-2")
        bset.add("id-3")
        assert len(bset) == 3

        # Adding 4th item should evict oldest (id-1)
        bset.add("id-4")
        assert len(bset) == 3
        assert "id-1" not in bset
        assert "id-2" in bset
        assert "id-3" in bset
        assert "id-4" in bset

    def test_zero_capacity_rejected(self) -> None:
        with pytest.raises(ValueError):
            BoundedIdSet(capacity=0)


# ===========================================================================
# StateStore Tests
# ===========================================================================


class TestStateStore:
    def test_first_event_initializes_state(self) -> None:
        store = StateStore()
        event = _make_event(symbol="AAPL", price="220.00", sequence=1)

        result = store.process_event(event)

        assert result.status == ProcessingStatus.PROCESSED
        assert result.symbol == "AAPL"

        state = store.get_symbol_state("AAPL")
        assert state is not None
        assert state.last_price == Decimal("220.00")
        assert state.previous_price is None
        assert state.last_provider_sequence == 1
        assert state.events_processed == 1
        assert state.duplicates_detected == 0
        assert state.out_of_order_detected == 0

    def test_second_event_advances_price(self) -> None:
        store = StateStore()
        e1 = _make_event(symbol="AAPL", price="220.00", sequence=1)
        e2 = _make_event(symbol="AAPL", price="225.50", sequence=2)

        store.process_event(e1)
        res2 = store.process_event(e2)

        assert res2.status == ProcessingStatus.PROCESSED
        state = store.get_symbol_state("AAPL")
        assert state is not None
        assert state.last_price == Decimal("225.50")
        assert state.previous_price == Decimal("220.00")
        assert state.last_provider_sequence == 2
        assert state.events_processed == 2

    def test_independent_symbol_state(self) -> None:
        store = StateStore()
        e_aapl = _make_event(symbol="AAPL", price="220.00", sequence=1)
        e_msft = _make_event(symbol="MSFT", price="410.00", sequence=10)

        store.process_event(e_aapl)
        store.process_event(e_msft)

        state_aapl = store.get_symbol_state("AAPL")
        state_msft = store.get_symbol_state("MSFT")

        assert state_aapl is not None
        assert state_msft is not None
        assert state_aapl.last_price == Decimal("220.00")
        assert state_aapl.last_provider_sequence == 1

        assert state_msft.last_price == Decimal("410.00")
        assert state_msft.last_provider_sequence == 10
        assert set(store.get_all_symbols()) == {"AAPL", "MSFT"}

    def test_duplicate_event_id_detected(self) -> None:
        store = StateStore()
        e1 = _make_event(symbol="AAPL", price="220.00", sequence=1, event_id="evt-dup-1")
        e1_dup = _make_event(symbol="AAPL", price="230.00", sequence=2, event_id="evt-dup-1")

        res1 = store.process_event(e1)
        assert res1.status == ProcessingStatus.PROCESSED

        res2 = store.process_event(e1_dup)
        assert res2.status == ProcessingStatus.DUPLICATE

        state = store.get_symbol_state("AAPL")
        assert state is not None
        # State must NOT have advanced
        assert state.last_price == Decimal("220.00")
        assert state.last_provider_sequence == 1
        assert state.events_processed == 1
        assert state.duplicates_detected == 1

    def test_duplicate_provider_sequence_detected(self) -> None:
        store = StateStore()
        e1 = _make_event(symbol="AAPL", price="220.00", sequence=10, event_id="evt-1")
        e2_same_seq = _make_event(symbol="AAPL", price="222.00", sequence=10, event_id="evt-2")

        res1 = store.process_event(e1)
        assert res1.status == ProcessingStatus.PROCESSED

        res2 = store.process_event(e2_same_seq)
        assert res2.status == ProcessingStatus.DUPLICATE

        state = store.get_symbol_state("AAPL")
        assert state is not None
        assert state.last_price == Decimal("220.00")
        assert state.duplicates_detected == 1

    def test_out_of_order_sequence_detected(self) -> None:
        store = StateStore()
        e1 = _make_event(symbol="AAPL", price="220.00", sequence=10)
        e2_late = _make_event(symbol="AAPL", price="215.00", sequence=5)

        res1 = store.process_event(e1)
        assert res1.status == ProcessingStatus.PROCESSED

        res2 = store.process_event(e2_late)
        assert res2.status == ProcessingStatus.OUT_OF_ORDER

        state = store.get_symbol_state("AAPL")
        assert state is not None
        # Must preserve the latest sequence and price
        assert state.last_price == Decimal("220.00")
        assert state.last_provider_sequence == 10
        assert state.events_processed == 1
        assert state.out_of_order_detected == 1

    def test_subsequent_in_order_event_advances_after_anomaly(self) -> None:
        store = StateStore()
        e1 = _make_event(symbol="AAPL", price="220.00", sequence=10)
        e_dup = _make_event(symbol="AAPL", price="220.00", sequence=10)
        e_ooo = _make_event(symbol="AAPL", price="215.00", sequence=8)
        e2 = _make_event(symbol="AAPL", price="228.00", sequence=11)

        store.process_event(e1)
        store.process_event(e_dup)
        store.process_event(e_ooo)
        res_final = store.process_event(e2)

        assert res_final.status == ProcessingStatus.PROCESSED
        state = store.get_symbol_state("AAPL")
        assert state is not None
        assert state.last_price == Decimal("228.00")
        assert state.previous_price == Decimal("220.00")
        assert state.last_provider_sequence == 11
        assert state.events_processed == 2
        assert state.duplicates_detected == 1
        assert state.out_of_order_detected == 1


# ===========================================================================
# StreamProcessor Record Processing Tests
# ===========================================================================


class TestStreamProcessorRecordProcessing:
    @pytest.mark.asyncio
    async def test_process_valid_record(self) -> None:
        cfg = ProcessorConfig(redis_enabled=False, kafka_publish_enabled=False)
        proc = StreamProcessor(cfg)
        event = _make_event(symbol="AAPL", price="220.00", sequence=1)
        payload = event.to_kafka_payload()

        result = await proc._process_single_record(payload, b"AAPL")

        assert result.status == ProcessingStatus.PROCESSED
        assert result.symbol == "AAPL"
        assert proc.metrics.events_consumed == 1
        assert proc.metrics.events_processed == 1
        assert proc.metrics.validation_errors == 0

    @pytest.mark.asyncio
    async def test_process_invalid_json_payload(self) -> None:
        cfg = ProcessorConfig(redis_enabled=False, kafka_publish_enabled=False)
        proc = StreamProcessor(cfg)

        result = await proc._process_single_record(b"CORRUPTED JSON {{{{", b"AAPL")

        assert result.status == ProcessingStatus.INVALID_PAYLOAD
        assert result.symbol == "AAPL"
        assert proc.metrics.validation_errors == 1
        assert proc.metrics.events_consumed == 0
        assert proc.metrics.events_processed == 0

    @pytest.mark.asyncio
    async def test_process_invalid_market_event_schema(self) -> None:
        cfg = ProcessorConfig(redis_enabled=False, kafka_publish_enabled=False)
        proc = StreamProcessor(cfg)

        bad_payload = json.dumps({"symbol": "AAPL", "price": -50}).encode("utf-8")
        result = await proc._process_single_record(bad_payload, b"AAPL")

        assert result.status == ProcessingStatus.INVALID_PAYLOAD
        assert proc.metrics.validation_errors == 1
        assert proc.metrics.events_processed == 0

    @pytest.mark.asyncio
    async def test_duplicate_record_metrics(self) -> None:
        cfg = ProcessorConfig(redis_enabled=False, kafka_publish_enabled=False)
        proc = StreamProcessor(cfg)
        event = _make_event(symbol="AAPL", price="220.00", sequence=1, event_id="evt-same")
        payload = event.to_kafka_payload()

        res1 = await proc._process_single_record(payload, b"AAPL")
        res2 = await proc._process_single_record(payload, b"AAPL")

        assert res1.status == ProcessingStatus.PROCESSED
        assert res2.status == ProcessingStatus.DUPLICATE
        assert proc.metrics.events_consumed == 2
        assert proc.metrics.events_processed == 1
        assert proc.metrics.duplicates_detected == 1

    @pytest.mark.asyncio
    async def test_out_of_order_record_metrics(self) -> None:
        cfg = ProcessorConfig(redis_enabled=False, kafka_publish_enabled=False)
        proc = StreamProcessor(cfg)
        e1 = _make_event(symbol="AAPL", price="220.00", sequence=10)
        e2_ooo = _make_event(symbol="AAPL", price="218.00", sequence=8)

        await proc._process_single_record(e1.to_kafka_payload(), b"AAPL")
        res2 = await proc._process_single_record(e2_ooo.to_kafka_payload(), b"AAPL")

        assert res2.status == ProcessingStatus.OUT_OF_ORDER
        assert proc.metrics.events_consumed == 2
        assert proc.metrics.events_processed == 1
        assert proc.metrics.out_of_order_detected == 1
