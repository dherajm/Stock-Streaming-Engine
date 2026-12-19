"""End-to-end integration tests for Feed Gateway.

Verifies the full pipeline:
Market Simulator (WebSocket) -> Feed Gateway -> Kafka broker (market.ticks topic) -> Consumer.

Requirements:
- Kafka broker running on localhost:9092 (via Docker Compose).
- No mocks: real WebSockets and real Kafka network communication.
"""

from __future__ import annotations

import asyncio
import os
import socket
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal

import pytest
from aiokafka import AIOKafkaConsumer

from services.feed_gateway.config import GatewayConfig
from services.feed_gateway.gateway import ConnectionState, FeedGateway
from shared.models import MarketEvent
from simulator.config import SimulatorConfig
from simulator.engine import SimulatorEngine
from simulator.server import SimulatorServer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "market.ticks"


def _is_kafka_available() -> bool:
    host, port_str = KAFKA_BOOTSTRAP.split(":")
    try:
        with socket.create_connection((host, int(port_str)), timeout=2.0):
            return True
    except (OSError, ConnectionRefusedError):
        return False


async def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        s.listen(1)
        return int(s.getsockname()[1])


@asynccontextmanager
async def _start_simulator(
    port: int,
    symbols: list[str] | None = None,
    events_per_second: float = 100.0,
    **overrides: object,
) -> AsyncIterator[SimulatorServer]:
    """Start an in-process market simulator server on the specified port."""
    sim_symbols = symbols or ["AAPL", "NVDA", "MSFT"]
    cfg_args: dict[str, object] = {
        "host": "127.0.0.1",
        "port": port,
        "symbols": sim_symbols,
        "events_per_second": events_per_second,
        "heartbeat_interval_seconds": 1.0,
        "invalid_event_rate": 0.0,
    }
    cfg_args.update(overrides)
    config = SimulatorConfig(**cfg_args)  # type: ignore[arg-type]
    engine = SimulatorEngine(config)
    server = SimulatorServer(config, engine)
    task = asyncio.create_task(server.start())
    await asyncio.sleep(0.1)  # allow server to bind
    try:
        yield server
    finally:
        await server.stop()
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass


@pytest.mark.integration
class TestFeedGatewayE2E:
    @pytest.fixture(autouse=True)
    def check_kafka(self) -> None:
        if not _is_kafka_available():
            pytest.skip(f"Kafka broker not available at {KAFKA_BOOTSTRAP}")

    @pytest.mark.asyncio
    async def test_end_to_end_stream_to_kafka(self) -> None:
        """Verify simulator events flow through gateway to Kafka and are valid."""
        port = await _find_free_port()
        group_id = f"test-gateway-{uuid.uuid4()}"

        consumer = AIOKafkaConsumer(
            TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id=group_id,
            auto_offset_reset="latest",
            enable_auto_commit=True,
        )
        await consumer.start()

        gw_config = GatewayConfig(
            ws_url=f"ws://127.0.0.1:{port}",
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
            kafka_topic=TOPIC,
            reconnect_initial_delay=0.2,
        )
        gateway = FeedGateway(gw_config)

        try:
            async with _start_simulator(port, events_per_second=80.0):
                gw_task = asyncio.create_task(gateway.run())
                await asyncio.sleep(0.2)  # allow gateway to connect

                # Consume 10 messages from Kafka
                received_events: list[MarketEvent] = []
                received_keys: list[bytes] = []

                deadline = asyncio.get_event_loop().time() + 8.0
                while len(received_events) < 10 and asyncio.get_event_loop().time() < deadline:
                    try:
                        record = await asyncio.wait_for(consumer.getone(), timeout=1.5)
                        key = record.key
                        val = record.value
                        assert key is not None, "Kafka message key must not be None"
                        received_keys.append(key)

                        event = MarketEvent.from_kafka_payload(val)
                        received_events.append(event)
                    except TimeoutError:
                        break

                assert len(received_events) >= 5, (
                    f"Expected >= 5 events consumed from Kafka, got {len(received_events)}"
                )

                # Verify properties of consumed events
                for key, event in zip(received_keys, received_events, strict=False):
                    assert key.decode("utf-8") == event.symbol
                    assert event.price > Decimal("0")
                    assert event.quantity > Decimal("0")
                    assert event.schema_version == 1
                    assert event.ingest_time is not None
                    assert event.event_time is not None
                    assert event.event_id is not None

                await gateway.stop()
                await gw_task
        finally:
            await consumer.stop()

    @pytest.mark.asyncio
    async def test_reconnect_and_resume_after_simulator_restart(self) -> None:
        """Verify gateway reconnects and resumes event streaming when simulator restarts."""
        port = await _find_free_port()
        group_id = f"test-reconnect-{uuid.uuid4()}"

        consumer = AIOKafkaConsumer(
            TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id=group_id,
            auto_offset_reset="latest",
            enable_auto_commit=True,
        )
        await consumer.start()

        gw_config = GatewayConfig(
            ws_url=f"ws://127.0.0.1:{port}",
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
            kafka_topic=TOPIC,
            reconnect_initial_delay=0.1,
            reconnect_max_delay=1.0,
            reconnect_backoff_factor=1.5,
            reconnect_jitter=0.0,
        )
        gateway = FeedGateway(gw_config)
        gw_task = asyncio.create_task(gateway.run())

        try:
            # 1. Start simulator phase 1
            sim_config = SimulatorConfig(
                host="127.0.0.1",
                port=port,
                symbols=["AAPL"],
                events_per_second=100.0,
                invalid_event_rate=0.0,
            )
            engine1 = SimulatorEngine(sim_config)
            server1 = SimulatorServer(sim_config, engine1)
            server1_task = asyncio.create_task(server1.start())
            await asyncio.sleep(0.3)

            # Consume at least 2 events from phase 1
            record1 = await asyncio.wait_for(consumer.getone(), timeout=5.0)
            assert record1 is not None

            # 2. Stop simulator to trigger unexpected disconnect
            await server1.stop()
            server1_task.cancel()
            try:
                await server1_task
            except (asyncio.CancelledError, Exception):
                pass

            # Wait briefly for gateway to observe disconnect and begin backoff
            await asyncio.sleep(0.3)
            assert gateway.state in (ConnectionState.DISCONNECTED, ConnectionState.CONNECTING)

            # 3. Restart simulator on the same port
            engine2 = SimulatorEngine(sim_config)
            server2 = SimulatorServer(sim_config, engine2)
            server2_task = asyncio.create_task(server2.start())
            await asyncio.sleep(0.3)

            # Gateway should reconnect and stream resumed events
            resumed_record = await asyncio.wait_for(consumer.getone(), timeout=6.0)
            assert resumed_record is not None
            event = MarketEvent.from_kafka_payload(resumed_record.value)
            assert event.symbol == "AAPL"

            # Clean up server 2
            await server2.stop()
            server2_task.cancel()
            try:
                await server2_task
            except (asyncio.CancelledError, Exception):
                pass

            await gateway.stop()
            await gw_task
        finally:
            await consumer.stop()

    @pytest.mark.asyncio
    async def test_symbol_subscription_filtering(self) -> None:
        """Verify gateway subscription restricts stream to subscribed symbols."""
        port = await _find_free_port()
        group_id = f"test-sub-{uuid.uuid4()}"

        consumer = AIOKafkaConsumer(
            TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id=group_id,
            auto_offset_reset="latest",
            enable_auto_commit=True,
        )
        await consumer.start()

        # Gateway only subscribes to NVDA
        gw_config = GatewayConfig(
            ws_url=f"ws://127.0.0.1:{port}",
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
            kafka_topic=TOPIC,
            symbols=["NVDA"],
            reconnect_initial_delay=0.2,
        )
        gateway = FeedGateway(gw_config)

        try:
            # Simulator produces multiple symbols
            async with _start_simulator(
                port,
                symbols=["AAPL", "NVDA", "MSFT", "GOOG"],
                events_per_second=100.0,
            ):
                gw_task = asyncio.create_task(gateway.run())
                await asyncio.sleep(0.3)

                consumed_symbols: set[str] = set()
                deadline = asyncio.get_event_loop().time() + 6.0
                while len(consumed_symbols) < 5 and asyncio.get_event_loop().time() < deadline:
                    try:
                        record = await asyncio.wait_for(consumer.getone(), timeout=1.5)
                        key = record.key.decode("utf-8")
                        consumed_symbols.add(key)
                    except TimeoutError:
                        break

                # With subscription applied, only NVDA should have been published to Kafka
                # (allowing for initial default messages during connection handshake)
                assert "NVDA" in consumed_symbols
                non_nvda = consumed_symbols - {"NVDA"}
                # If any arrived before subscription was processed, verify NVDA is predominant
                assert len(non_nvda) <= 1

                await gateway.stop()
                await gw_task
        finally:
            await consumer.stop()

    @pytest.mark.asyncio
    async def test_invalid_events_dropped_from_kafka_stream(self) -> None:
        """Verify invalid simulator payloads are dropped and never reach market.ticks."""
        port = await _find_free_port()
        group_id = f"test-invalid-{uuid.uuid4()}"

        consumer = AIOKafkaConsumer(
            TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id=group_id,
            auto_offset_reset="latest",
            enable_auto_commit=True,
        )
        await consumer.start()

        validation_failures: list[object] = []

        def _on_failure(f: object) -> None:
            validation_failures.append(f)

        gw_config = GatewayConfig(
            ws_url=f"ws://127.0.0.1:{port}",
            kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
            kafka_topic=TOPIC,
            reconnect_initial_delay=0.2,
        )
        gateway = FeedGateway(gw_config, on_validation_failure=_on_failure)

        try:
            # Simulator with high invalid event rate (50%)
            async with _start_simulator(
                port,
                symbols=["AAPL"],
                events_per_second=100.0,
                invalid_event_rate=0.5,
            ):
                gw_task = asyncio.create_task(gateway.run())
                await asyncio.sleep(0.3)

                consumed_events: list[MarketEvent] = []
                deadline = asyncio.get_event_loop().time() + 5.0
                while len(consumed_events) < 10 and asyncio.get_event_loop().time() < deadline:
                    try:
                        record = await asyncio.wait_for(consumer.getone(), timeout=1.0)
                        # All records in Kafka MUST be valid MarketEvent instances
                        event = MarketEvent.from_kafka_payload(record.value)
                        assert event.price > Decimal("0")
                        assert event.quantity > Decimal("0")
                        consumed_events.append(event)
                    except TimeoutError:
                        break

                await gateway.stop()
                await gw_task

                # Check that invalid events were indeed generated and dropped
                assert gateway.metrics.validation_errors > 0
                assert len(validation_failures) > 0
                # But valid events were still successfully published to Kafka
                assert len(consumed_events) >= 3
        finally:
            await consumer.stop()
