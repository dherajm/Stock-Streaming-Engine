"""Feed Gateway service.

Connects to upstream market simulator feed over WebSocket, validates and normalizes
events, and publishes canonical MarketEvents to Kafka.

Reference: docs/architecture.md §5, docs/requirements.md §6
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

from services.feed_gateway import metrics as prom
from services.feed_gateway.config import GatewayConfig
from services.feed_gateway.normalizer import ValidationFailure, normalize_and_validate
from services.feed_gateway.producer import GatewayKafkaProducer
from shared.models import DLQEvent

# Pseudo-topic recorded as ``original_topic`` for events rejected before they
# ever reached Kafka (ADR-020).
GATEWAY_DLQ_ORIGIN = "feed.websocket"

logger = logging.getLogger(__name__)


class ConnectionState(StrEnum):
    """Lifecycle state of the Feed Gateway connection."""

    DISCONNECTED = "DISCONNECTED"
    CONNECTING = "CONNECTING"
    CONNECTED = "CONNECTED"
    STOPPING = "STOPPING"


@dataclass
class GatewayMetrics:
    """Telemetry metrics maintained by the Feed Gateway."""

    messages_received: int = 0
    events_published: int = 0
    validation_errors: int = 0
    dlq_events: int = 0
    dlq_publish_errors: int = 0
    reconnect_count: int = 0
    connection_state: ConnectionState = ConnectionState.DISCONNECTED


class FeedGateway:
    """Feed Gateway ingestion service."""

    def __init__(
        self,
        config: GatewayConfig,
        producer: GatewayKafkaProducer | None = None,
        on_validation_failure: Callable[[ValidationFailure], None] | None = None,
    ) -> None:
        self._config = config
        self._producer = producer or GatewayKafkaProducer(config)
        self._on_validation_failure = on_validation_failure
        self._state: ConnectionState = ConnectionState.DISCONNECTED
        self._metrics = GatewayMetrics()
        self._stop_event = asyncio.Event()
        self._current_ws: ClientConnection | None = None
        self._reconnect_attempts = 0

    @property
    def state(self) -> ConnectionState:
        """Current connection state."""
        return self._state

    @property
    def metrics(self) -> GatewayMetrics:
        """Current gateway metrics."""
        self._metrics.connection_state = self._state
        return self._metrics

    @property
    def config(self) -> GatewayConfig:
        """Gateway configuration."""
        return self._config

    def _set_state(self, new_state: ConnectionState) -> None:
        self._state = new_state
        prom.CONNECTED.set(1 if new_state == ConnectionState.CONNECTED else 0)
        self._metrics.connection_state = new_state
        logger.debug("FeedGateway state changed to %s", new_state.value)

    def calculate_backoff_delay(self, attempt: int) -> float:
        """Calculate exponential backoff delay with jitter."""
        base_delay = self._config.reconnect_initial_delay * (
            self._config.reconnect_backoff_factor**attempt
        )
        capped_delay = min(base_delay, self._config.reconnect_max_delay)

        if self._config.reconnect_jitter > 0:
            jitter_max = capped_delay * self._config.reconnect_jitter
            jitter = random.uniform(-jitter_max, jitter_max)
            return max(0.0, capped_delay + jitter)
        return capped_delay

    async def _subscribe(self, ws: ClientConnection) -> None:
        """Send subscription request for configured symbols."""
        if not self._config.symbols:
            return

        payload = {
            "action": "subscribe",
            "symbols": self._config.symbols,
        }
        logger.info("Sending subscription for symbols: %s", self._config.symbols)
        await ws.send(json.dumps(payload))

    async def _handle_message(self, raw_message: str | bytes) -> None:
        """Normalize, validate, and publish an incoming message."""
        self._metrics.messages_received += 1
        prom.MESSAGES_RECEIVED.inc()
        event, failure = normalize_and_validate(raw_message)

        if failure is not None:
            self._metrics.validation_errors += 1
            prom.VALIDATION_ERRORS.labels(failure.error_type.value).inc()
            logger.warning(
                "Invalid message [%s]: %s",
                failure.error_type.value,
                failure.error_message.splitlines()[0][:300],
            )
            await self._publish_dlq(failure)
            if self._on_validation_failure is not None:
                try:
                    self._on_validation_failure(failure)
                except Exception as exc:
                    logger.exception("Error in on_validation_failure callback: %s", exc)
            return

        if event is not None:
            await self._producer.send(event)
            self._metrics.events_published += 1
            prom.EVENTS_PUBLISHED.inc()

    async def _publish_dlq(self, failure: ValidationFailure) -> None:
        """Route a validation failure to market.dlq (ADR-020).

        A DLQ publish error is logged and counted but does not stop ingestion:
        the gateway has no upstream offset to rewind, so blocking here would
        stall healthy traffic (docs/decisions.md ADR-009).
        """
        if not self._config.dlq_enabled:
            return
        payload: dict[str, object] | str = failure.raw_payload
        event_id: str | None = None
        try:
            parsed = json.loads(failure.raw_payload)
            if isinstance(parsed, dict):
                payload = parsed
                maybe_id = parsed.get("event_id")
                event_id = maybe_id if isinstance(maybe_id, str) and maybe_id else None
        except (json.JSONDecodeError, TypeError):
            pass
        dlq = DLQEvent(
            event_id=event_id,
            original_topic=GATEWAY_DLQ_ORIGIN,
            original_partition=0,
            original_offset=self._metrics.messages_received,
            error_type=failure.error_type,
            error_message=failure.error_message[:2000],
            retry_count=1,
            failed_at=failure.failed_at,
            source="feed-gateway",
            original_payload=payload,
        )
        try:
            await self._producer.send_dlq(dlq)
            self._metrics.dlq_events += 1
            prom.DLQ_EVENTS.labels(failure.error_type.value).inc()
        except Exception as exc:  # broker errors vary; never block ingestion
            self._metrics.dlq_publish_errors += 1
            prom.DLQ_PUBLISH_ERRORS.inc()
            logger.error("Failed to publish DLQ record %s: %s", dlq.dlq_id, exc)

    async def _connect_and_stream(self) -> None:
        """Establish WebSocket connection and process incoming messages."""
        self._set_state(ConnectionState.CONNECTING)
        logger.info("Connecting to upstream WebSocket: %s", self._config.ws_url)

        async with connect(
            self._config.ws_url,
            ping_interval=self._config.ping_interval,
            ping_timeout=self._config.ping_timeout,
        ) as ws:
            self._current_ws = ws
            self._set_state(ConnectionState.CONNECTED)
            self._reconnect_attempts = 0
            logger.info("Connected to upstream WebSocket feed.")

            # Resubscribe after connecting/reconnecting
            await self._subscribe(ws)

            # Receive and process messages until disconnected or stopped
            async for raw_message in ws:
                if self._stop_event.is_set():
                    break
                await self._handle_message(raw_message)

    async def run(self) -> None:
        """Run the Feed Gateway service until stopped."""
        self._stop_event.clear()
        self._reconnect_attempts = 0

        # Start Kafka producer
        await self._producer.start()

        try:
            while not self._stop_event.is_set():
                try:
                    await self._connect_and_stream()
                except ConnectionClosed as exc:
                    if self._stop_event.is_set():
                        break
                    logger.warning("Upstream WebSocket connection closed: %s", exc)
                except (OSError, TimeoutError, Exception) as exc:
                    if self._stop_event.is_set():
                        break
                    logger.warning(
                        "Upstream connection failure (%s): %s",
                        type(exc).__name__,
                        exc,
                        exc_info=True,
                    )
                finally:
                    self._current_ws = None
                    if not self._stop_event.is_set():
                        self._set_state(ConnectionState.DISCONNECTED)

                if self._stop_event.is_set():
                    break

                self._metrics.reconnect_count += 1
                prom.RECONNECTS.inc()
                delay = self.calculate_backoff_delay(self._reconnect_attempts)
                self._reconnect_attempts += 1
                logger.info(
                    "Reconnecting in %.2fs (attempt #%d)...",
                    delay,
                    self._reconnect_attempts,
                )
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                    # If stop_event was set during wait, loop will exit
                    break
                except TimeoutError:
                    # Normal backoff elapsed; retry connection
                    pass
        finally:
            self._set_state(ConnectionState.STOPPING)
            await self._cleanup()
            self._set_state(ConnectionState.DISCONNECTED)

    async def _cleanup(self) -> None:
        """Clean up open resources."""
        if self._current_ws is not None:
            try:
                await self._current_ws.close()
            except (OSError, ConnectionClosed) as exc:
                logger.debug("Error closing upstream WebSocket: %s", exc)
            self._current_ws = None

        await self._producer.stop()

    async def stop(self) -> None:
        """Signal the gateway to stop cleanly."""
        logger.info("Stopping Feed Gateway...")
        self._stop_event.set()
        if self._current_ws is not None:
            try:
                await self._current_ws.close()
            except (OSError, ConnectionClosed) as exc:
                logger.debug("Error closing upstream WebSocket: %s", exc)
