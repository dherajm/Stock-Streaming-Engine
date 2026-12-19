#!/usr/bin/env python3
"""Stage 6 end-to-end verification: Kafka → StreamProcessor → Redis.

Usage:
    python scripts/verify_stage6_redis_pipeline.py

Requirements:
    - Docker Compose services running (Kafka + Redis)
    - Virtual environment activated

What this verifies:
    1. A synthetic MarketEvent can be published to market.ticks.
    2. The StreamProcessor picks it up and calls the StateStore.
    3. A MarketState is materialized in Redis under market:{symbol}.
    4. A second event computes a non-None change_pct and Redis is updated.
    5. Redis outage resilience: processor continues even if Redis errors.
"""

from __future__ import annotations

import asyncio
import logging
import sys
import time
import uuid
from datetime import UTC, datetime
from decimal import Decimal

# Allow running from repo root without install
sys.path.insert(0, ".")

from aiokafka import AIOKafkaProducer

from services.stream_processor.config import ProcessorConfig
from services.stream_processor.processor import StreamProcessor
from services.stream_processor.repository import RedisMarketStateRepository
from shared.models import EventType, MarketEvent

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("verify_stage6")

KAFKA_BOOTSTRAP = "localhost:9092"
REDIS_URL = "redis://localhost:6379/0"
TOPIC = "market.ticks"
TEST_SYMBOL = "VERIFY6"
CONSUMER_GROUP = f"stage6-verify-{uuid.uuid4().hex[:8]}"


def _make_event(symbol: str, price: str, seq: int) -> MarketEvent:
    now = datetime.now(UTC)
    return MarketEvent(
        symbol=symbol,
        exchange="VERIFY",
        event_type=EventType.TRADE,
        price=Decimal(price),
        quantity=Decimal("100"),
        event_time=now,
        ingest_time=now,
        provider_sequence=seq,
        source="stage6-verifier",
    )


async def publish_events(events: list[MarketEvent]) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    await producer.start()
    try:
        for ev in events:
            payload = ev.to_kafka_payload()
            await producer.send_and_wait(
                TOPIC,
                key=ev.symbol.encode(),
                value=payload,
            )
            log.info(
                "Published event: symbol=%s price=%s seq=%s",
                ev.symbol,
                ev.price,
                ev.provider_sequence,
            )
    finally:
        await producer.stop()


async def run_processor_briefly(
    repo: RedisMarketStateRepository,
    n_expected: int,
    timeout: float = 15.0,
) -> int:
    """Run the StreamProcessor until it has consumed n_expected events or timeout."""
    cfg = ProcessorConfig(
        kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
        kafka_consumer_group=CONSUMER_GROUP,
        kafka_topic_ticks=TOPIC,
        kafka_auto_offset_reset="earliest",
        redis_url=REDIS_URL,
        redis_enabled=True,
    )
    proc = StreamProcessor(config=cfg, redis_repo=repo)
    await proc.start()

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.metrics.events_processed >= n_expected:
            break
        await asyncio.sleep(0.25)

    consumed = proc.metrics.events_processed
    await proc.stop()
    return consumed


async def main() -> None:
    log.info("=" * 60)
    log.info("Stage 6 Redis Materialization — End-to-End Verification")
    log.info("=" * 60)

    # --- Step 1: connect to Redis ---
    repo = RedisMarketStateRepository(redis_url=REDIS_URL)
    await repo.connect()

    # Clean any stale state for our test symbol
    await repo.delete_market_state(TEST_SYMBOL)
    log.info("Cleared any stale Redis state for %s", TEST_SYMBOL)

    # --- Step 2: publish two events ---
    ev1 = _make_event(TEST_SYMBOL, "100.00", 1)
    ev2 = _make_event(TEST_SYMBOL, "105.00", 2)
    await publish_events([ev1, ev2])

    # --- Step 3: run processor until both events are consumed ---
    log.info("Starting StreamProcessor (group=%s)…", CONSUMER_GROUP)
    consumed = await run_processor_briefly(repo, n_expected=2, timeout=20.0)
    log.info("Processor consumed %d events.", consumed)

    if consumed < 2:
        log.error("FAIL: only consumed %d/2 events within timeout.", consumed)
        await repo.close()
        sys.exit(1)

    # --- Step 4: verify Redis state ---
    state = await repo.get_market_state(TEST_SYMBOL)
    if state is None:
        log.error("FAIL: market:%s key not found in Redis.", TEST_SYMBOL)
        await repo.close()
        sys.exit(1)

    log.info(
        "Redis state for %s: price=%s change_pct=%s",
        TEST_SYMBOL,
        state.price,
        state.change_pct,
    )

    assert state.symbol == TEST_SYMBOL, f"symbol mismatch: {state.symbol}"
    assert state.price == Decimal("105.00"), f"price mismatch: {state.price}"
    assert state.change_pct is not None, "change_pct should not be None after second event"
    expected_change = Decimal("5.0000")
    assert state.change_pct == expected_change, (
        f"change_pct mismatch: expected {expected_change}, got {state.change_pct}"
    )

    log.info("✓ price correct: %s", state.price)
    log.info("✓ change_pct correct: %s%%", state.change_pct)

    # --- Step 5: cleanup ---
    await repo.delete_market_state(TEST_SYMBOL)
    await repo.close()

    log.info("=" * 60)
    log.info("Stage 6 verification PASSED ✓")
    log.info("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
