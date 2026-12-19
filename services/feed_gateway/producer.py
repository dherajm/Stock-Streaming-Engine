"""Asynchronous Kafka producer for the Feed Gateway service.

Publishes canonical MarketEvent instances to the Kafka market.ticks topic
partitioned by symbol.

Reference: docs/architecture.md §6.1, docs/decisions.md ADR-003, ADR-004
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from aiokafka import AIOKafkaProducer

from services.feed_gateway.config import GatewayConfig
from services.feed_gateway.metrics import DELIVERY_ERRORS
from shared.models import DLQEvent, MarketEvent

logger = logging.getLogger(__name__)


class GatewayKafkaProducer:
    """Asynchronous Kafka producer publishing MarketEvent payloads."""

    def __init__(
        self,
        config: GatewayConfig,
        on_delivery_error: Callable[[Exception, MarketEvent], None] | None = None,
    ) -> None:
        self._config = config
        self._on_delivery_error = on_delivery_error
        self._producer: AIOKafkaProducer | None = None
        self._started = False

    @property
    def is_started(self) -> bool:
        """Return True if the producer has been started."""
        return self._started

    async def start(self) -> None:
        """Initialize and start the Kafka producer."""
        if self._started:
            return

        logger.info(
            "Starting Kafka producer (bootstrap_servers=%s, client_id=%s, acks=%s)...",
            self._config.kafka_bootstrap_servers,
            self._config.client_id,
            self._config.producer_acks,
        )

        acks: int | str
        if self._config.producer_acks == "all":
            acks = "all"
        else:
            try:
                acks = int(self._config.producer_acks)
            except ValueError:
                acks = 1

        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._config.kafka_bootstrap_servers,
            client_id=self._config.client_id,
            acks=acks,
            enable_idempotence=False,  # at-least-once semantics per ADR-004
        )
        await self._producer.start()
        self._started = True
        logger.info("Kafka producer started successfully.")

    async def stop(self) -> None:
        """Flush pending messages and stop the Kafka producer."""
        if not self._started or self._producer is None:
            return

        logger.info("Stopping Kafka producer...")
        try:
            await self._producer.stop()
        except Exception as exc:
            logger.warning("Error stopping Kafka producer: %s", exc)
        finally:
            self._started = False
            self._producer = None
            logger.info("Kafka producer stopped.")

    async def send(self, event: MarketEvent) -> None:
        """Publish a MarketEvent to Kafka.

        The key is set to the instrument symbol (UTF-8 bytes) to ensure
        partition ordering per ADR-003.
        """
        if not self._started or self._producer is None:
            raise RuntimeError("Kafka producer is not started. Call start() first.")

        key = event.kafka_key().encode("utf-8")
        value = event.to_kafka_payload()
        topic = self._config.kafka_topic

        fut = await self._producer.send(topic, value=value, key=key)

        def _done_callback(f: Any) -> None:
            exc = f.exception()
            if exc is not None:
                DELIVERY_ERRORS.inc()
                logger.error(
                    "Failed to deliver event %s (symbol=%s) to %s: %s",
                    event.event_id,
                    event.symbol,
                    topic,
                    exc,
                )
                if self._on_delivery_error is not None:
                    try:
                        self._on_delivery_error(exc, event)
                    except Exception as callback_exc:
                        logger.exception("Error in on_delivery_error callback: %s", callback_exc)

        fut.add_done_callback(_done_callback)

    async def send_and_wait(self, event: MarketEvent) -> None:
        """Publish a MarketEvent and wait for broker acknowledgment.

        Useful for integration tests and scenarios requiring synchronous confirmation.
        """
        if not self._started or self._producer is None:
            raise RuntimeError("Kafka producer is not started. Call start() first.")

        key = event.kafka_key().encode("utf-8")
        value = event.to_kafka_payload()
        topic = self._config.kafka_topic

        await self._producer.send_and_wait(topic, value=value, key=key)

    async def send_dlq(self, dlq: DLQEvent, fallback_key: str = "unknown") -> None:
        """Publish a DLQEvent to the configured DLQ topic and wait for the ack."""
        if not self._started or self._producer is None:
            raise RuntimeError("Kafka producer is not started. Call start() first.")
        await self._producer.send_and_wait(
            self._config.dlq_topic,
            value=dlq.to_kafka_payload(),
            key=dlq.kafka_key(fallback=fallback_key).encode("utf-8"),
        )
