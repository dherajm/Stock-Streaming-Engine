"""End-to-end tests for Stages 6-10 against live Kafka and Redis.

Covers:
- Redis materialization of market:, metrics: and signal: state
- A simulated volatility spike producing a SignalEvent on market.signals and in Redis
- Poison events routed to market.dlq while healthy events continue
- DLQ replay (with a repair patch) re-entering market.ticks and normal processing
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from decimal import Decimal

import pytest
from redis.exceptions import RedisError

from services.dlq_replayer.replayer import DLQReplayer, ReplayError, find_records, read_dlq
from services.stream_processor.config import ProcessorConfig
from services.stream_processor.processor import StreamProcessor
from services.stream_processor.state import ProcessingResult, ProcessingStatus
from shared.models import DLQErrorType, DLQEvent, MarketState, SignalEvent
from shared.repository import RedisStateRepository
from tests.integration.conftest import (
    KAFKA_BOOTSTRAP,
    REDIS_URL,
    TopicTail,
    make_event,
    publish_events,
    publish_raw,
    unique_symbol,
    wait_for_assignment,
    wait_until,
)

pytestmark = [pytest.mark.integration, pytest.mark.usefixtures("require_kafka", "require_redis")]


@pytest.fixture
async def repo() -> AsyncIterator[RedisStateRepository]:
    r = RedisStateRepository(REDIS_URL)
    await r.connect()
    yield r
    await r.close()


@pytest.fixture
async def processor() -> AsyncIterator[tuple[StreamProcessor, list[ProcessingResult]]]:
    results: list[ProcessingResult] = []
    cfg = ProcessorConfig(
        kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
        consumer_group=f"test-pipeline-{uuid.uuid4()}",
        auto_offset_reset="latest",
        redis_url=REDIS_URL,
        stat_window_size=30,
        stat_min_observations=20,
        commit_interval_records=10,
        metrics_enabled=False,
    )
    proc = StreamProcessor(cfg, on_result=results.append)
    task = asyncio.create_task(proc.run())
    await wait_for_assignment(proc)
    yield proc, results
    await proc.stop()
    await task


class TestRedisRepositoryLive:
    async def test_write_read_update_market_state(self, repo: RedisStateRepository) -> None:
        sym = unique_symbol()
        ev = make_event(sym, "10.5", 1)
        await repo.set_market_state(
            MarketState(symbol=sym, price=ev.price, quantity=ev.quantity, event_time=ev.event_time)
        )
        first = await repo.get_market_state(sym)
        assert first is not None and first.price == Decimal("10.5")
        await repo.set_market_state(
            MarketState(
                symbol=sym,
                price=Decimal("11"),
                quantity=ev.quantity,
                change_pct=Decimal("4.7619"),
                event_time=ev.event_time,
            )
        )
        second = await repo.get_market_state(sym)
        assert second is not None
        assert second.price == Decimal("11")
        assert second.change_pct == Decimal("4.7619")
        assert sym in await repo.list_symbols()
        assert await repo.delete_market_state(sym) is True
        assert await repo.get_market_state(sym) is None

    async def test_unreachable_redis_is_reported(self) -> None:
        bad = RedisStateRepository("redis://127.0.0.1:1/0", socket_timeout=0.2)
        await bad.connect()  # must not raise
        assert await bad.ping() is False
        with pytest.raises(RedisError):
            await bad.get_market_state("AAPL")
        await bad.close()


class TestSignalPipeline:
    async def test_spike_produces_signal_in_kafka_and_redis(
        self,
        processor: tuple[StreamProcessor, list[ProcessingResult]],
        repo: RedisStateRepository,
    ) -> None:
        proc, results = processor
        sym = unique_symbol("S")
        price = 100.0
        events = []
        for i in range(1, 41):
            price *= 1.001 if i % 2 else 0.999
            events.append(make_event(sym, f"{price:.6f}", i))
        spike = make_event(sym, f"{price * 1.05:.6f}", 41)
        events.append(spike)

        async with TopicTail("market.signals") as tail:
            await publish_events(events)
            raw = await tail.collect(lambda k, v: k == sym.encode(), want=1, timeout=15)

        assert len(raw) == 1, "expected exactly one VOLATILITY_SPIKE signal"
        sig = SignalEvent.from_kafka_payload(raw[0])
        assert sig.event_id == spike.event_id
        assert sig.z_score >= 3.0

        assert await wait_until(lambda: proc.metrics.events_processed >= 41, timeout=10)
        await asyncio.sleep(0.5)
        stored = await repo.get_signal(sym)
        assert stored is not None and stored.signal_id == sig.signal_id
        recent = await repo.get_recent_signals(100)
        assert any(s.signal_id == sig.signal_id for s in recent)
        metrics = await repo.get_metrics_state(sym)
        assert metrics is not None and metrics.z_score is not None and metrics.z_score >= 3.0
        market = await repo.get_market_state(sym)
        assert market is not None and market.price == spike.price


class TestDLQPipeline:
    async def test_poison_goes_to_dlq_and_good_events_continue(
        self,
        processor: tuple[StreamProcessor, list[ProcessingResult]],
        repo: RedisStateRepository,
    ) -> None:
        proc, results = processor
        sym = unique_symbol("P")
        good1 = make_event(sym, "50", 1)
        good2 = make_event(sym, "51", 2)
        poison = json.loads(make_event(sym, "50", 99, event_id=f"poison-{sym}").to_kafka_payload())
        poison["price"] = "-1"

        async with TopicTail("market.dlq") as tail:
            await publish_raw(
                "market.ticks",
                [
                    (sym.encode(), good1.to_kafka_payload()),
                    (sym.encode(), json.dumps(poison).encode()),
                    (sym.encode(), b"{definitely not json"),
                    (sym.encode(), good2.to_kafka_payload()),
                ],
            )
            raw = await tail.collect(lambda k, v: k == sym.encode(), want=2, timeout=15)

        assert len(raw) == 2
        dlqs = [DLQEvent.from_kafka_payload(r) for r in raw]
        by_type = {d.error_type: d for d in dlqs}
        assert DLQErrorType.INVALID_PRICE in by_type
        assert DLQErrorType.SCHEMA_VALIDATION in by_type
        assert by_type[DLQErrorType.INVALID_PRICE].event_id == f"poison-{sym}"
        assert all(d.original_topic == "market.ticks" for d in dlqs)
        assert all(d.source == "stream-processor" for d in dlqs)

        assert await wait_until(
            lambda: sum(1 for r in results if r.symbol == sym and r.status == "PROCESSED") == 2
        )
        await asyncio.sleep(0.3)
        state = await repo.get_market_state(sym)
        assert state is not None and state.price == Decimal("51")

    async def test_dlq_inspect_and_replay_with_patch(
        self,
        processor: tuple[StreamProcessor, list[ProcessingResult]],
        repo: RedisStateRepository,
    ) -> None:
        proc, results = processor
        sym = unique_symbol("R")
        bad = json.loads(make_event(sym, "70", 5, event_id=f"fixme-{sym}").to_kafka_payload())
        bad["quantity"] = "0"

        async with TopicTail("market.dlq") as tail:
            await publish_raw("market.ticks", [(sym.encode(), json.dumps(bad).encode())])
            assert await tail.collect(lambda k, v: k == sym.encode(), want=1, timeout=15)

        records = find_records(await read_dlq(KAFKA_BOOTSTRAP), event_id=f"fixme-{sym}")
        assert len(records) == 1
        rec = records[0]
        assert rec.event.error_type == DLQErrorType.INVALID_QUANTITY

        replayer = DLQReplayer(KAFKA_BOOTSTRAP)
        with pytest.raises(ReplayError):
            await replayer.replay(rec)  # unrepaired payload is refused

        await replayer.replay(rec, patch={"quantity": "25"})
        assert await wait_until(
            lambda: any(
                r.symbol == sym and r.status == ProcessingStatus.PROCESSED for r in results
            ),
            timeout=15,
        )
        await asyncio.sleep(0.3)
        state = await repo.get_market_state(sym)
        assert state is not None
        assert state.quantity == Decimal("25")
        assert state.price == Decimal("70")
