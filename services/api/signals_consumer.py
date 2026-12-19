"""Consumes ``market.signals`` with an API-instance-specific consumer group.

Kafka unavailability never takes the API down: the consumer retries with
bounded backoff and reports its state through ``/ready`` and metrics.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Awaitable, Callable

from aiokafka import AIOKafkaConsumer
from pydantic import ValidationError

from services.api import metrics as prom
from shared.models import SignalEvent

logger = logging.getLogger(__name__)


class SignalsConsumer:
    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_prefix: str,
        on_signal: Callable[[SignalEvent], Awaitable[object]],
    ) -> None:
        self._bootstrap = bootstrap_servers
        self._topic = topic
        self._group_id = f"{group_prefix}-{uuid.uuid4().hex[:8]}"
        self._on_signal = on_signal
        self.connected = False

    @property
    def group_id(self) -> str:
        return self._group_id

    async def run(self, stop: asyncio.Event) -> None:
        delay = 0.5
        while not stop.is_set():
            consumer = AIOKafkaConsumer(
                self._topic,
                bootstrap_servers=self._bootstrap,
                group_id=self._group_id,
                auto_offset_reset="latest",
                enable_auto_commit=True,
            )
            try:
                await consumer.start()
                self.connected = True
                delay = 0.5
                logger.info("Signals consumer started (group=%s)", self._group_id)
                while not stop.is_set():
                    batch = await consumer.getmany(timeout_ms=500)
                    for msgs in batch.values():
                        for m in msgs:
                            try:
                                sig = SignalEvent.from_kafka_payload(m.value)
                            except ValidationError as exc:
                                logger.warning("Ignoring invalid SignalEvent: %s", exc)
                                continue
                            prom.SIGNALS_RECEIVED.inc()
                            await self._on_signal(sig)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # Kafka client raises many error types
                logger.warning("Signals consumer error (retrying in %.1fs): %s", delay, exc)
            finally:
                self.connected = False
                try:
                    await consumer.stop()
                except Exception as exc:
                    logger.debug("Error stopping signals consumer: %s", exc)
            if not stop.is_set():
                try:
                    await asyncio.wait_for(stop.wait(), delay)
                except TimeoutError:
                    pass
                delay = min(delay * 2, 10.0)
