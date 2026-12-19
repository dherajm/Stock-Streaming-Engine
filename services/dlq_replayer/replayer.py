"""DLQ inspection and replay (Stage 10, ADR-010).

Replayed events are re-published to ``market.ticks`` with ``key = symbol`` so
they pass through the exact same validation, deduplication, statistics and
materialization path as live traffic. The replayer never writes to Redis.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from aiokafka import AIOKafkaConsumer, TopicPartition
from pydantic import ValidationError

from shared.kafka import KafkaPublisher, Publisher, topic_partitions
from shared.models import DLQEvent, MarketEvent

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DLQRecord:
    """A DLQEvent together with its own position in the DLQ topic."""

    event: DLQEvent
    partition: int
    offset: int


class ReplayError(Exception):
    """Raised when a DLQ record cannot be replayed as requested."""


async def read_dlq(
    bootstrap_servers: str, topic: str = "market.dlq", timeout_ms: int = 1000
) -> list[DLQRecord]:
    """Read every record currently in the DLQ topic (oldest first).

    Uses manual partition assignment without a consumer group, so inspection
    never commits offsets or disturbs other consumers.
    """
    consumer = AIOKafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        group_id=None,
    )
    await consumer.start()
    records: list[DLQRecord] = []
    try:
        partitions = await topic_partitions(bootstrap_servers, topic)
        tps = [TopicPartition(topic, p) for p in partitions]
        if not tps:
            return []
        consumer.assign(tps)
        await consumer.seek_to_beginning(*tps)
        end_offsets: dict[TopicPartition, int] = await consumer.end_offsets(tps)
        remaining = {tp for tp in tps if end_offsets[tp] > 0}

        while remaining:
            batch = await consumer.getmany(*remaining, timeout_ms=timeout_ms)
            if not batch:
                break
            for tp, msgs in batch.items():
                for msg in msgs:
                    try:
                        dlq = DLQEvent.from_kafka_payload(msg.value)
                    except ValidationError as exc:
                        logger.warning(
                            "Skipping unreadable DLQ record %s[%d]@%d: %s",
                            topic,
                            tp.partition,
                            msg.offset,
                            exc,
                        )
                        continue
                    records.append(DLQRecord(dlq, tp.partition, msg.offset))
                if await consumer.position(tp) >= end_offsets[tp]:
                    remaining.discard(tp)
    finally:
        await consumer.stop()
    records.sort(key=lambda r: r.event.failed_at)
    return records


def find_records(
    records: list[DLQRecord],
    event_id: str | None = None,
    dlq_id: str | None = None,
    original_partition: int | None = None,
    original_offset: int | None = None,
    original_topic: str | None = None,
) -> list[DLQRecord]:
    """Filter records by event ID, DLQ ID and/or original Kafka location."""
    out = []
    for r in records:
        e = r.event
        if event_id is not None and e.event_id != event_id:
            continue
        if dlq_id is not None and e.dlq_id != dlq_id:
            continue
        if original_partition is not None and e.original_partition != original_partition:
            continue
        if original_offset is not None and e.original_offset != original_offset:
            continue
        if original_topic is not None and e.original_topic != original_topic:
            continue
        out.append(r)
    return out


def build_replay_payload(
    dlq: DLQEvent, patch: dict[str, Any] | None = None, now: datetime | None = None
) -> tuple[str, bytes]:
    """Return ``(symbol, value)`` for re-publishing a DLQ record to market.ticks.

    * ``patch`` lets an operator repair fields (e.g. a corrected price).
    * ``ingest_time`` is set to *now* when the original payload never reached
      Kafka (gateway-origin rejects), because the replayer is then the
      ingestion point.
    * The repaired payload is validated against ``MarketEvent`` up front, so
      an unrepaired poison event is refused instead of bouncing straight back
      into the DLQ.
    """
    payload: Any = dlq.original_payload
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError as exc:
            if patch is None:
                raise ReplayError(
                    "Original payload is not JSON; supply a full replacement with --patch."
                ) from exc
            payload = {}
    if not isinstance(payload, dict):
        raise ReplayError("Original payload is not a JSON object.")

    merged = dict(payload)
    if patch:
        merged.update(patch)
    if not merged.get("ingest_time"):
        merged["ingest_time"] = (now or datetime.now(UTC)).isoformat().replace("+00:00", "Z")
    if not merged.get("event_id") and dlq.event_id:
        merged["event_id"] = dlq.event_id

    try:
        event = MarketEvent.model_validate(merged)
    except ValidationError as exc:
        raise ReplayError(f"Payload is still invalid and would fail again: {exc}") from exc
    return event.symbol, event.to_kafka_payload()


class DLQReplayer:
    """Re-publishes DLQ records to the market.ticks topic."""

    def __init__(
        self,
        bootstrap_servers: str,
        ticks_topic: str = "market.ticks",
        publisher: Publisher | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._ticks_topic = ticks_topic
        self._publisher: Publisher = publisher or KafkaPublisher(
            bootstrap_servers, client_id="dlq-replayer"
        )
        self._clock = clock or (lambda: datetime.now(UTC))

    async def replay(
        self, record: DLQRecord, patch: dict[str, Any] | None = None, dry_run: bool = False
    ) -> bytes:
        symbol, value = build_replay_payload(record.event, patch, self._clock())
        logger.info(
            "Replaying dlq_id=%s event_id=%s (orig %s[%d]@%d, %s) -> %s key=%s%s",
            record.event.dlq_id,
            record.event.event_id,
            record.event.original_topic,
            record.event.original_partition,
            record.event.original_offset,
            record.event.error_type.value,
            self._ticks_topic,
            symbol,
            " (dry run)" if dry_run else "",
        )
        if not dry_run:
            await self._publisher.start()
            try:
                await self._publisher.send_and_wait(
                    self._ticks_topic, symbol.encode("utf-8"), value
                )
            finally:
                await self._publisher.stop()
        return value
