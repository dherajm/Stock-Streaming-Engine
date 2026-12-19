"""WebSocket integration tests for the market simulator.

These tests start a real asyncio WebSocket server on a random port, connect
to it, receive events, and validate them against the canonical MarketEvent
schema.

No external network access, no Kafka, no Redis is required.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal

import pytest
from websockets.asyncio.client import connect

from shared.models import MarketEvent
from simulator.config import SimulatorConfig
from simulator.engine import SimulatorEngine
from simulator.server import SimulatorServer

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _test_config(port: int, **overrides: object) -> SimulatorConfig:
    """SimulatorConfig wired to a specific port, suitable for integration tests."""
    defaults: dict[str, object] = {
        "host": "127.0.0.1",
        "port": port,
        "symbols": ["AAPL", "NVDA"],
        "events_per_second": 200.0,  # fast so tests receive events quickly
        "volatility": 0.001,
        "random_seed": 99,
        "anomaly_rate": 0.0,
        "duplicate_rate": 0.0,
        "out_of_order_rate": 0.0,
        "invalid_event_rate": 0.0,
        "quantity_min": Decimal("1"),
        "quantity_max": Decimal("500"),
        "heartbeat_interval_seconds": 1.0,
        "source": "sim-test",
        "initial_prices": {
            "AAPL": Decimal("200.00"),
            "NVDA": Decimal("800.00"),
        },
    }
    defaults.update(overrides)
    return SimulatorConfig(**defaults)  # type: ignore[arg-type]


async def _find_free_port() -> int:
    """Return an available ephemeral TCP port."""
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        s.listen(1)
        return int(s.getsockname()[1])


@pytest.fixture()
def event_loop_policy() -> None:
    """Use the default asyncio event loop policy."""
    return None


@asynccontextmanager
async def _server_context(
    config: SimulatorConfig,
) -> AsyncIterator[SimulatorServer]:
    """Async context manager that starts a server and stops it on exit."""
    engine = SimulatorEngine(config)
    server = SimulatorServer(config, engine)
    task = asyncio.create_task(server.start())
    # Give the server a moment to bind.
    await asyncio.sleep(0.1)
    try:
        yield server
    finally:
        await server.stop()
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass


async def _collect_messages(uri: str, count: int, timeout: float = 5.0) -> list[str]:
    """Connect to *uri*, collect *count* messages, then disconnect."""
    messages: list[str] = []
    async with connect(uri) as ws:
        while len(messages) < count:
            try:
                msg = await asyncio.wait_for(ws.recv(), timeout=timeout)
                messages.append(str(msg))
            except TimeoutError:
                break
    return messages


# ===========================================================================
# Tests
# ===========================================================================


@pytest.mark.integration
class TestSimulatorWebSocket:
    @pytest.mark.asyncio
    async def test_server_starts_and_accepts_connection(self) -> None:
        """Server must start and accept a WebSocket connection."""
        port = await _find_free_port()
        config = _test_config(port)
        async with _server_context(config):
            uri = f"ws://127.0.0.1:{port}"
            async with connect(uri) as ws:
                # Just connecting without error is sufficient for this test.
                assert ws is not None

    @pytest.mark.asyncio
    async def test_client_receives_valid_market_events(self) -> None:
        """Received JSON must deserialize into a valid MarketEvent."""
        port = await _find_free_port()
        config = _test_config(port)
        async with _server_context(config):
            uri = f"ws://127.0.0.1:{port}"
            messages = await _collect_messages(uri, count=5)
            assert len(messages) >= 1, "Expected to receive at least 1 message"
            for raw in messages:
                data = json.loads(raw)
                event = MarketEvent(**data)
                assert event.price > 0
                assert event.quantity > 0
                assert event.schema_version == 1

    @pytest.mark.asyncio
    async def test_multiple_events_received(self) -> None:
        """Client should receive more than one event within a short window."""
        port = await _find_free_port()
        config = _test_config(port)
        async with _server_context(config):
            uri = f"ws://127.0.0.1:{port}"
            messages = await _collect_messages(uri, count=10, timeout=3.0)
            assert len(messages) >= 2, f"Expected >=2 events, got {len(messages)}"

    @pytest.mark.asyncio
    async def test_multiple_symbols_produced(self) -> None:
        """Events for more than one symbol should appear in the stream."""
        port = await _find_free_port()
        config = _test_config(port, events_per_second=500.0)
        async with _server_context(config):
            uri = f"ws://127.0.0.1:{port}"
            messages = await _collect_messages(uri, count=30, timeout=3.0)
            symbols = {json.loads(m).get("symbol") for m in messages}
            assert len(symbols) >= 2, f"Expected >=2 symbols, got {symbols}"

    @pytest.mark.asyncio
    async def test_client_disconnect_handled_gracefully(self) -> None:
        """Server must continue running after a client disconnects."""
        port = await _find_free_port()
        config = _test_config(port)
        async with _server_context(config):
            uri = f"ws://127.0.0.1:{port}"
            # First client connects and disconnects.
            async with connect(uri) as ws:
                await ws.recv()  # receive one message

            # Server should still accept a second client.
            await asyncio.sleep(0.05)
            messages = await _collect_messages(uri, count=3, timeout=2.0)
            assert len(messages) >= 1, "Server should still serve after first client disconnects"

    @pytest.mark.asyncio
    async def test_multiple_simultaneous_clients(self) -> None:
        """Multiple clients should each receive events independently."""
        port = await _find_free_port()
        config = _test_config(port, events_per_second=500.0)
        async with _server_context(config):
            uri = f"ws://127.0.0.1:{port}"

            async def collect(n: int, target_uri: str = uri) -> list[str]:
                return await _collect_messages(target_uri, count=n, timeout=3.0)

            results = await asyncio.gather(collect(5), collect(5), collect(5))
            for msgs in results:
                assert len(msgs) >= 1, "Each client should receive at least 1 message"

    @pytest.mark.asyncio
    async def test_event_source_field(self) -> None:
        """source field in events should match the configured simulator source."""
        port = await _find_free_port()
        config = _test_config(port)
        async with _server_context(config):
            uri = f"ws://127.0.0.1:{port}"
            messages = await _collect_messages(uri, count=3)
            for raw in messages:
                data = json.loads(raw)
                assert data.get("source") == config.source

    @pytest.mark.asyncio
    async def test_subscription_filters_symbols(self) -> None:
        """After subscribing to AAPL only, client should receive AAPL events.

        The server default is to send all symbols.  Once the client sends a
        subscribe message the server will restrict to the requested set.  We
        therefore:
          1. Connect.
          2. Send the subscribe message immediately.
          3. Drain any messages that arrived before the server processed it
             (small window due to network/async scheduling).
          4. Collect a further batch and assert no non-AAPL symbols appear.
        """
        port = await _find_free_port()
        # Use many symbols to make it unlikely that only AAPL appears by chance.
        config = _test_config(
            port,
            symbols=["AAPL", "NVDA", "MSFT", "GOOG", "AMZN"],
            events_per_second=500.0,
        )
        async with _server_context(config):
            uri = f"ws://127.0.0.1:{port}"
            async with connect(uri) as ws:
                # Subscribe to AAPL immediately after connecting.
                await ws.send(json.dumps({"action": "subscribe", "symbols": ["AAPL"]}))
                # Drain messages for a short window to let the subscribe be applied.
                drain_deadline = asyncio.get_event_loop().time() + 0.1
                while asyncio.get_event_loop().time() < drain_deadline:
                    try:
                        await asyncio.wait_for(ws.recv(), timeout=0.05)
                    except TimeoutError:
                        break

                # Now collect the post-subscription messages.
                symbols_received: set[str] = set()
                for _ in range(15):
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                        data = json.loads(raw)
                        symbols_received.add(data.get("symbol", ""))
                    except TimeoutError:
                        break

            # Post-subscription messages should only be AAPL.
            non_aapl = symbols_received - {"AAPL"}
            assert not non_aapl, f"Expected only AAPL post-subscription, got {non_aapl}"

    @pytest.mark.asyncio
    async def test_event_validates_with_canonical_model(self) -> None:
        """Every received payload must satisfy the canonical MarketEvent schema."""
        port = await _find_free_port()
        config = _test_config(port)
        async with _server_context(config):
            uri = f"ws://127.0.0.1:{port}"
            messages = await _collect_messages(uri, count=10, timeout=3.0)
            assert messages, "No messages received"
            for raw in messages:
                # This will raise if any field is invalid.
                MarketEvent.from_kafka_payload(raw.encode("utf-8"))
