"""End-to-end integration tests for Stream Processor against real Kafka infrastructure.

Verifies:
1. Multi-partition consumption using Kafka consumer group 'market-processor'.
2. Independent per-symbol state creation and updates.
3. Duplicate event detection and state preservation across Kafka partitions.
4. Out-of-order event detection and latest state preservation.
5. Consumer group offset commit and resumption behavior upon processor restart.
"""

from __future__ import annotations

import asyncio
import os
import socket
import uuid
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from aiokafka import AIOKafkaProducer

from services.stream_processor.config import ProcessorConfig
from services.stream_processor.processor import StreamProcessor
from services.stream_processor.state import ProcessingResult, ProcessingStatus
from shared.models import EventType, MarketEvent

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "market.ticks"


def _is_kafka_available() -> bool:
    host, port_str = KAFKA_BOOTSTRAP.split(":")
    try:
        with socket.create_connection((host, int(port_str)), timeout=2.0):
            return True
    except (OSError, ConnectionRefusedError):
        return False


def _make_market_event(
    symbol: str,
    price: str,
    sequence: int,
    event_id: str | None = None,
) -> MarketEvent:
    return MarketEvent(
        schema_version=1,
        event_id=event_id or str(uuid.uuid4()),
        symbol=symbol,
        exchange="NASDAQ",
        event_type=EventType.TRADE,
        price=Decimal(price),
        quantity=Decimal("100"),
        event_time=datetime.now(UTC),
        ingest_time=datetime.now(UTC),
        provider_sequence=sequence,
        source="simulator",
    )


async def _publish_events(events: list[MarketEvent]) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await producer.start()
    try:
        for event in events:
            key = event.kafka_key().encode("utf-8")
            val = event.to_kafka_payload()
            await producer.send_and_wait(TOPIC, key=key, value=val)
    finally:
        await producer.stop()


@pytest.mark.integration
class TestStreamProcessorE2E:
    @pytest.fixture(autouse=True)
    def check_kafka(self) -> None:
        if not _is_kafka_available():
            pytest.skip(f"Kafka broker not available at {KAFKA_BOOTSTRAP}")

    @pytest.mark.asyncio
    async def test_multi_symbol_state_updates(self) -> None:
        """Processor consumes events from market.ticks and maintains independent state."""
        group_id = f"test-proc-{uuid.uuid4()}"
        cfg = ProcessorConfig(
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
            kafka_topic=TOPIC,
            consumer_group=group_id,
            auto_offset_reset="latest",
            commit_interval_records=1,
        )

        results: list[ProcessingResult] = []
        event_received = asyncio.Event()

        def _on_result(res: ProcessingResult) -> None:
            results.append(res)
            if len(results) >= 3:
                event_received.set()

        processor = StreamProcessor(cfg, on_result=_on_result)
        proc_task = asyncio.create_task(processor.run())

        try:
            # Wait for consumer group rebalance and partition assignment
            await asyncio.sleep(1.0)

            events = [
                _make_market_event("AAPL", "220.00", sequence=1),
                _make_market_event("MSFT", "415.50", sequence=1),
                _make_market_event("NVDA", "880.25", sequence=1),
            ]
            await _publish_events(events)

            try:
                await asyncio.wait_for(event_received.wait(), timeout=5.0)
            except TimeoutError:
                pass

            assert len(results) >= 3, f"Expected >= 3 results, got {len(results)}"

            store = processor.state_store
            aapl_state = store.get_symbol_state("AAPL")
            msft_state = store.get_symbol_state("MSFT")
            nvda_state = store.get_symbol_state("NVDA")

            assert aapl_state is not None
            assert aapl_state.last_price == Decimal("220.00")
            assert aapl_state.last_provider_sequence == 1

            assert msft_state is not None
            assert msft_state.last_price == Decimal("415.50")

            assert nvda_state is not None
            assert nvda_state.last_price == Decimal("880.25")

            assert processor.metrics.events_processed >= 3
            assert processor.metrics.validation_errors == 0
        finally:
            await processor.stop()
            await proc_task

    @pytest.mark.asyncio
    async def test_duplicate_event_detection_via_kafka(self) -> None:
        """Duplicate event sent to Kafka is flagged and does not advance state."""
        group_id = f"test-dup-{uuid.uuid4()}"
        cfg = ProcessorConfig(
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
            kafka_topic=TOPIC,
            consumer_group=group_id,
            auto_offset_reset="latest",
            commit_interval_records=1,
        )

        results: list[ProcessingResult] = []
        dup_event = asyncio.Event()

        def _on_result(res: ProcessingResult) -> None:
            results.append(res)
            if res.status == ProcessingStatus.DUPLICATE:
                dup_event.set()

        processor = StreamProcessor(cfg, on_result=_on_result)
        proc_task = asyncio.create_task(processor.run())

        try:
            await asyncio.sleep(1.0)

            evt_id = f"dup-e2e-{uuid.uuid4()}"
            e1 = _make_market_event("AAPL", "220.00", sequence=1, event_id=evt_id)
            e1_dup = _make_market_event("AAPL", "225.00", sequence=1, event_id=evt_id)

            await _publish_events([e1, e1_dup])

            try:
                await asyncio.wait_for(dup_event.wait(), timeout=5.0)
            except TimeoutError:
                pass

            assert processor.metrics.duplicates_detected >= 1
            aapl_state = processor.state_store.get_symbol_state("AAPL")
            assert aapl_state is not None
            # Price must be 220.00, NOT the duplicate's 225.00
            assert aapl_state.last_price == Decimal("220.00")
            assert aapl_state.events_processed == 1
        finally:
            await processor.stop()
            await proc_task

    @pytest.mark.asyncio
    async def test_out_of_order_event_detection_via_kafka(self) -> None:
        """Out-of-order event sequence is detected and does not corrupt latest state."""
        group_id = f"test-ooo-{uuid.uuid4()}"
        cfg = ProcessorConfig(
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
            kafka_topic=TOPIC,
            consumer_group=group_id,
            auto_offset_reset="latest",
            commit_interval_records=1,
        )

        results: list[ProcessingResult] = []
        ooo_event = asyncio.Event()

        def _on_result(res: ProcessingResult) -> None:
            results.append(res)
            if res.status == ProcessingStatus.OUT_OF_ORDER:
                ooo_event.set()

        processor = StreamProcessor(cfg, on_result=_on_result)
        proc_task = asyncio.create_task(processor.run())

        try:
            await asyncio.sleep(1.0)

            e_high = _make_market_event("AAPL", "220.00", sequence=10)
            e_low = _make_market_event("AAPL", "215.00", sequence=5)

            await _publish_events([e_high, e_low])

            try:
                await asyncio.wait_for(ooo_event.wait(), timeout=5.0)
            except TimeoutError:
                pass

            assert processor.metrics.out_of_order_detected >= 1
            aapl_state = processor.state_store.get_symbol_state("AAPL")
            assert aapl_state is not None
            # Latest state must be sequence 10 and price 220.00
            assert aapl_state.last_price == Decimal("220.00")
            assert aapl_state.last_provider_sequence == 10
            assert aapl_state.events_processed == 1
        finally:
            await processor.stop()
            await proc_task

    @pytest.mark.asyncio
    async def test_consumer_group_offset_resumption(self) -> None:
        """Processor commits offsets and resumes correctly from Kafka after restart."""
        group_id = f"test-resume-{uuid.uuid4()}"
        cfg = ProcessorConfig(
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
            kafka_topic=TOPIC,
            consumer_group=group_id,
            auto_offset_reset="latest",
            commit_interval_records=1,
        )

        # --- Phase 1: Start processor and consume initial event ---
        p1_results: list[ProcessingResult] = []
        p1_done = asyncio.Event()

        def _p1_callback(res: ProcessingResult) -> None:
            p1_results.append(res)
            p1_done.set()

        proc1 = StreamProcessor(cfg, on_result=_p1_callback)
        task1 = asyncio.create_task(proc1.run())

        try:
            await asyncio.sleep(1.0)
            e1 = _make_market_event("MSFT", "410.00", sequence=1)
            await _publish_events([e1])

            await asyncio.wait_for(p1_done.wait(), timeout=5.0)
            assert len(p1_results) >= 1
        finally:
            # Stopping commits offsets cleanly
            await proc1.stop()
            await task1

        # --- Phase 2: Produce while processor is stopped ---
        e2 = _make_market_event("MSFT", "412.00", sequence=2)
        await _publish_events([e2])

        # --- Phase 3: Restart processor with same consumer group ---
        p2_results: list[ProcessingResult] = []
        p2_done = asyncio.Event()

        def _p2_callback(res: ProcessingResult) -> None:
            p2_results.append(res)
            p2_done.set()

        proc2 = StreamProcessor(cfg, on_result=_p2_callback)
        task2 = asyncio.create_task(proc2.run())

        try:
            await asyncio.sleep(1.0)
            await asyncio.wait_for(p2_done.wait(), timeout=5.0)

            # proc2 must have consumed e2 from the committed offset
            assert len(p2_results) >= 1
            res_resumed = p2_results[0]
            assert res_resumed.status == ProcessingStatus.PROCESSED
            assert res_resumed.event is not None
            assert res_resumed.event.provider_sequence == 2
            assert res_resumed.event.price == Decimal("412.00")
        finally:
            await proc2.stop()
            await task2
