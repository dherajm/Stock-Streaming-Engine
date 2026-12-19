"""Shared helpers for integration tests that need live Kafka / Redis."""

from __future__ import annotations

import asyncio
import os
import socket
import time
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import cast

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

from services.stream_processor.processor import StreamProcessor
from shared.kafka import topic_partitions
from shared.models import EventType, MarketEvent

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")


def port_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=2.0):
            return True
    except OSError:
        return False


def kafka_available() -> bool:
    host, port = KAFKA_BOOTSTRAP.split(",")[0].split(":")
    return port_open(host, int(port))


def redis_available() -> bool:
    hostport = REDIS_URL.split("//", 1)[1].split("/", 1)[0]
    host, port = hostport.split(":")
    return port_open(host, int(port))


@pytest.fixture
def require_kafka() -> None:
    if not kafka_available():
        pytest.skip(f"Kafka not available at {KAFKA_BOOTSTRAP}")


@pytest.fixture
def require_redis() -> None:
    if not redis_available():
        pytest.skip(f"Redis not available at {REDIS_URL}")


_created_symbols: list[str] = []


def unique_symbol(prefix: str = "T") -> str:
    sym = (prefix + uuid.uuid4().hex[:7]).upper()
    _created_symbols.append(sym)
    return sym


@pytest.fixture(scope="session", autouse=True)
def _cleanup_test_symbols() -> object:
    """Remove Redis state written for test-only symbols after the session."""
    yield
    if not _created_symbols or not redis_available():
        return
    import json

    import redis

    client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        keys = [f"{ns}:{s}" for s in _created_symbols for ns in ("market", "metrics", "signal")]
        client.delete(*keys)
        names = set(_created_symbols)
        for raw in cast(list[str], client.lrange("signals:recent", 0, -1)):
            if json.loads(raw).get("symbol") in names:
                client.lrem("signals:recent", 0, raw)
    finally:
        client.close()


def make_event(
    symbol: str, price: str | float, seq: int, event_id: str | None = None
) -> MarketEvent:
    now = datetime.now(UTC)
    return MarketEvent(
        event_id=event_id or str(uuid.uuid4()),
        symbol=symbol,
        exchange="SIM",
        event_type=EventType.TRADE,
        price=Decimal(str(price)),
        quantity=Decimal("10"),
        event_time=now,
        ingest_time=now,
        provider_sequence=seq,
        source="integration-test",
    )


async def publish_raw(topic: str, items: list[tuple[bytes | None, bytes]]) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await producer.start()
    try:
        for key, value in items:
            await producer.send_and_wait(topic, key=key, value=value)
    finally:
        await producer.stop()


async def publish_events(events: list[MarketEvent], topic: str = "market.ticks") -> None:
    await publish_raw(topic, [(e.kafka_key().encode(), e.to_kafka_payload()) for e in events])


async def wait_for_assignment(processor: StreamProcessor, timeout: float = 15.0) -> None:
    """Wait until the processor's consumer has partitions assigned."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if processor.metrics.assigned_partitions:
            await asyncio.sleep(0.3)
            return
        await asyncio.sleep(0.1)
    raise TimeoutError("processor never received a partition assignment")


async def wait_until(predicate: object, timeout: float = 10.0, interval: float = 0.1) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if callable(predicate) and predicate():
            return True
        await asyncio.sleep(interval)
    return bool(callable(predicate) and predicate())


class TopicTail:
    """Reads records appended to a topic after construction (no consumer group)."""

    def __init__(self, topic: str) -> None:
        self.topic = topic
        self._consumer: AIOKafkaConsumer | None = None

    async def __aenter__(self) -> TopicTail:
        self._consumer = AIOKafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, group_id=None)
        await self._consumer.start()
        parts = await topic_partitions(KAFKA_BOOTSTRAP, self.topic)
        tps = [TopicPartition(self.topic, p) for p in parts]
        self._consumer.assign(tps)
        await self._consumer.seek_to_end(*tps)
        for tp in tps:  # resolve positions now so later records are not skipped
            await self._consumer.position(tp)
        return self

    async def __aexit__(self, *exc: object) -> None:
        if self._consumer is not None:
            await self._consumer.stop()

    async def collect(self, match: object, want: int = 1, timeout: float = 10.0) -> list[bytes]:
        assert self._consumer is not None
        found: list[bytes] = []
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and len(found) < want:
            batch = await self._consumer.getmany(timeout_ms=300)
            for msgs in batch.values():
                for m in msgs:
                    if callable(match) and match(m.key, m.value):
                        found.append(m.value)
        return found
