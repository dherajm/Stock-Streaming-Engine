"""Thin asynchronous Kafka publisher shared by the processor and DLQ replayer.

Semantics are at-least-once (ADR-004): idempotence is disabled, ``acks`` is
configurable, and callers that need a delivery guarantee before committing
consumer offsets call :meth:`flush` or :meth:`send_and_wait`.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any, Protocol

from aiokafka import AIOKafkaProducer

logger = logging.getLogger(__name__)


class Publisher(Protocol):
    """Interface the Stream Processor depends on (lets tests inject fakes)."""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def send(self, topic: str, key: bytes | None, value: bytes) -> None: ...

    async def send_and_wait(self, topic: str, key: bytes | None, value: bytes) -> None: ...

    async def flush(self) -> None: ...


class KafkaPublisher:
    """AIOKafkaProducer wrapper with error accounting for fire-and-forget sends."""

    def __init__(
        self,
        bootstrap_servers: str,
        client_id: str,
        acks: int | str = "all",
        linger_ms: int = 5,
        on_error: Callable[[Exception], None] | None = None,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._client_id = client_id
        self._acks = acks
        self._linger_ms = linger_ms
        self._on_error = on_error
        self._producer: AIOKafkaProducer | None = None

    @property
    def is_started(self) -> bool:
        return self._producer is not None

    async def start(self) -> None:
        if self._producer is not None:
            return
        producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            client_id=self._client_id,
            acks=self._acks,
            linger_ms=self._linger_ms,
            enable_idempotence=False,
        )
        await producer.start()
        self._producer = producer
        logger.info("Kafka publisher %s started (%s)", self._client_id, self._bootstrap_servers)

    async def stop(self) -> None:
        if self._producer is None:
            return
        try:
            await self._producer.stop()
        finally:
            self._producer = None
            logger.info("Kafka publisher %s stopped", self._client_id)

    def _require(self) -> AIOKafkaProducer:
        if self._producer is None:
            raise RuntimeError("Kafka publisher is not started. Call start() first.")
        return self._producer

    async def send(self, topic: str, key: bytes | None, value: bytes) -> None:
        """Enqueue a record; delivery errors are reported through ``on_error``."""
        fut: asyncio.Future[Any] = await self._require().send(topic, value=value, key=key)

        def _done(f: asyncio.Future[Any]) -> None:
            if f.cancelled():
                return
            exc = f.exception()
            if exc is None:
                return
            logger.error("Kafka delivery to %s failed: %s", topic, exc)
            if self._on_error is not None and isinstance(exc, Exception):
                self._on_error(exc)

        fut.add_done_callback(_done)

    async def send_and_wait(self, topic: str, key: bytes | None, value: bytes) -> None:
        """Publish and wait for the broker acknowledgement (raises on failure)."""
        await self._require().send_and_wait(topic, value=value, key=key)

    async def flush(self) -> None:
        """Wait until every enqueued record is acknowledged."""
        if self._producer is not None:
            await self._producer.flush()


async def topic_partitions(bootstrap_servers: str, topic: str) -> list[int]:
    """Return the partition ids of ``topic`` (empty if it does not exist)."""
    from aiokafka.admin import AIOKafkaAdminClient

    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers)
    await admin.start()
    try:
        described = await admin.describe_topics([topic])
    finally:
        await admin.close()
    for t in described:
        if t.get("topic") == topic and t.get("error_code", 0) == 0:
            return sorted(int(p["partition"]) for p in t.get("partitions", []))
    return []


async def ensure_topics(
    bootstrap_servers: str, topics: list[str], partitions: int, replication_factor: int = 1
) -> list[str]:
    """Create any of ``topics`` that do not exist yet; return the ones created."""
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic

    missing = [t for t in topics if not await topic_partitions(bootstrap_servers, t)]
    if not missing:
        return []
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers)
    await admin.start()
    try:
        await admin.create_topics(
            [
                NewTopic(t, num_partitions=partitions, replication_factor=replication_factor)
                for t in missing
            ]
        )
    finally:
        await admin.close()
    return missing


async def delete_topics(bootstrap_servers: str, topics: list[str]) -> None:
    """Delete ``topics`` (used by tests and the load harness for scratch topics)."""
    from aiokafka.admin import AIOKafkaAdminClient

    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers)
    await admin.start()
    try:
        await admin.delete_topics(topics)
    finally:
        await admin.close()
