"""Unit tests for signal generation (Stage 8) and DLQ routing (Stage 9)."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock

import pytest

from services.stream_processor.config import ProcessorConfig
from services.stream_processor.processor import StreamProcessor
from services.stream_processor.signals import SignalGenerator
from services.stream_processor.state import ProcessingStatus
from services.stream_processor.statistics import StatisticsEngine, StatsSnapshot
from shared.models import (
    DLQErrorType,
    DLQEvent,
    EventType,
    MarketEvent,
    MetricsState,
    SignalEvent,
    SignalType,
)
from shared.repository import RedisStateRepository


@dataclass
class FakePublisher:
    """In-memory Publisher capturing records."""

    sent: list[tuple[str, bytes | None, bytes]] = field(default_factory=list)
    flushed: int = 0
    fail_waits: bool = False

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def send(self, topic: str, key: bytes | None, value: bytes) -> None:
        self.sent.append((topic, key, value))

    async def send_and_wait(self, topic: str, key: bytes | None, value: bytes) -> None:
        if self.fail_waits:
            raise ConnectionError("broker unavailable")
        self.sent.append((topic, key, value))

    async def flush(self) -> None:
        self.flushed += 1

    def on(self, topic: str) -> list[tuple[bytes | None, bytes]]:
        return [(k, v) for t, k, v in self.sent if t == topic]


def _event(symbol: str, price: str, seq: int, event_id: str | None = None) -> MarketEvent:
    now = datetime.now(UTC)
    return MarketEvent(
        event_id=event_id or f"{symbol}-{seq}",
        symbol=symbol,
        exchange="SIM",
        event_type=EventType.TRADE,
        price=Decimal(price),
        quantity=Decimal("10"),
        event_time=now,
        ingest_time=now,
        provider_sequence=seq,
        source="test",
    )


def _ready(z: float | None, ret: float = 0.05) -> StatsSnapshot:
    return StatsSnapshot(ret, 0.0, 0.01, z, 50, Decimal("100"), True)


def _processor(**overrides: Any) -> tuple[StreamProcessor, FakePublisher, AsyncMock]:
    # Per-event writes keep single-record assertions simple; batching is
    # exercised explicitly where redis_batch_writes=True is passed.
    overrides.setdefault("redis_batch_writes", False)
    cfg = ProcessorConfig(
        stat_window_size=20,
        stat_min_observations=10,
        volatility_threshold=3.0,
        retry_backoff_seconds=0.0,
        **overrides,
    )
    pub = FakePublisher()
    repo = AsyncMock(spec=RedisStateRepository)
    return StreamProcessor(cfg, redis_repo=repo, publisher=pub), pub, repo


# ---------------------------------------------------------------------------
# SignalGenerator
# ---------------------------------------------------------------------------


class TestSignalGenerator:
    def test_threshold_must_be_positive(self) -> None:
        with pytest.raises(ValueError):
            SignalGenerator(0)

    def test_no_signal_below_threshold(self) -> None:
        assert SignalGenerator(3.0).evaluate(_event("AAPL", "100", 1), _ready(2.99)) is None

    @pytest.mark.parametrize("z", [3.0, 4.5, -3.0, -7.2])
    def test_signal_at_or_above_threshold_both_directions(self, z: float) -> None:
        sig = SignalGenerator(3.0).evaluate(_event("AAPL", "100", 1), _ready(z))
        assert sig is not None
        assert sig.z_score == z
        assert sig.signal_type == SignalType.VOLATILITY_SPIKE

    def test_no_signal_when_not_ready(self) -> None:
        stats = StatsSnapshot(0.5, 0.0, 0.01, 50.0, 3, Decimal("1"), False)
        assert SignalGenerator(3.0).evaluate(_event("AAPL", "100", 1), stats) is None

    def test_no_signal_when_z_undefined(self) -> None:
        assert SignalGenerator(3.0).evaluate(_event("AAPL", "100", 1), _ready(None)) is None

    def test_signal_schema_round_trip(self) -> None:
        ev = _event("NVDA", "154.28", 7)
        sig = SignalGenerator(3.0).evaluate(ev, _ready(4.37, 0.0214))
        assert sig is not None
        payload = json.loads(sig.to_kafka_payload())
        assert payload["return"] == pytest.approx(0.0214)
        assert payload["event_id"] == ev.event_id
        assert payload["model_version"] == "volatility-v1"
        assert payload["event_time"].endswith("Z")
        assert SignalEvent.from_kafka_payload(sig.to_kafka_payload()) == sig
        assert sig.kafka_key() == "NVDA"


# ---------------------------------------------------------------------------
# Processor: statistics + signals + Redis materialization
# ---------------------------------------------------------------------------


async def _feed_oscillating(proc: StreamProcessor, symbol: str, n: int) -> float:
    price = 100.0
    for i in range(1, n + 1):
        price *= 1.001 if i % 2 else 0.999
        await proc._process_single_record(
            _event(symbol, f"{price:.6f}", i).to_kafka_payload(), symbol.encode()
        )
    return price


class TestProcessorSignals:
    async def test_spike_produces_signal_on_kafka_and_redis(self) -> None:
        proc, pub, repo = _processor()
        price = await _feed_oscillating(proc, "NVDA", 30)
        assert pub.on("market.signals") == []

        spike = _event("NVDA", f"{price * 1.05:.6f}", 31)
        res = await proc._process_single_record(spike.to_kafka_payload(), b"NVDA")

        assert res.status == ProcessingStatus.PROCESSED
        assert res.signal is not None and res.signal.z_score >= 3.0
        signals = pub.on("market.signals")
        assert len(signals) == 1
        key, value = signals[0]
        assert key == b"NVDA"
        assert SignalEvent.from_kafka_payload(value).event_id == spike.event_id
        repo.set_signal.assert_awaited_once()
        assert proc.metrics.signals_generated == 1

    async def test_metrics_state_materialized(self) -> None:
        proc, _, repo = _processor()
        await _feed_oscillating(proc, "AAPL", 15)
        last: MetricsState = repo.set_metrics_state.call_args[0][0]
        assert last.symbol == "AAPL"
        assert last.observations == 13  # 14 returns, scored against 13 trailing
        assert last.z_score is not None
        assert last.window_size == 20

    async def test_duplicates_do_not_touch_statistics(self) -> None:
        proc, _, _ = _processor()
        ev1 = _event("AAPL", "100", 1)
        ev2 = _event("AAPL", "101", 2)
        await proc._process_single_record(ev1.to_kafka_payload(), b"AAPL")
        await proc._process_single_record(ev2.to_kafka_payload(), b"AAPL")
        await proc._process_single_record(ev2.to_kafka_payload(), b"AAPL")
        stats = proc.statistics.get("AAPL")
        assert stats is not None and stats.observations == 1

    async def test_batched_writes_coalesce_per_symbol(self) -> None:
        proc, _, repo = _processor(redis_batch_writes=True)
        for i, p in enumerate(["100", "101", "102"], start=1):
            await proc._process_single_record(_event("AAPL", p, i).to_kafka_payload(), b"AAPL")
        repo.set_market_state.assert_not_awaited()
        await proc._flush_pending_writes()
        repo.write_batch.assert_awaited_once()
        markets = repo.write_batch.call_args[0][0]
        assert len(markets) == 1 and markets[0].price == Decimal("102")


# ---------------------------------------------------------------------------
# Processor: DLQ routing and retry
# ---------------------------------------------------------------------------


class TestProcessorDLQ:
    async def test_malformed_json_goes_to_dlq_with_metadata(self) -> None:
        proc, pub, _ = _processor()
        res = await proc._process_single_record(b"{not json", b"AAPL", "market.ticks", 4, 1234)
        assert res.status == ProcessingStatus.INVALID_PAYLOAD
        dlq = pub.on("market.dlq")
        assert len(dlq) == 1
        key, value = dlq[0]
        rec = DLQEvent.from_kafka_payload(value)
        assert key == b"AAPL"  # fallback key = original Kafka key
        assert rec.error_type == DLQErrorType.SCHEMA_VALIDATION
        assert rec.original_partition == 4
        assert rec.original_offset == 1234
        assert rec.original_topic == "market.ticks"
        assert rec.original_payload == "{not json"
        assert rec.source == "stream-processor"
        assert rec.retry_count == 1

    @pytest.mark.parametrize(
        "mutation,expected",
        [
            ({"price": "-5"}, DLQErrorType.INVALID_PRICE),
            ({"quantity": "0"}, DLQErrorType.INVALID_QUANTITY),
            ({"event_time": "not-a-time"}, DLQErrorType.INVALID_TIMESTAMP),
            ({"event_type": "QUOTE"}, DLQErrorType.UNSUPPORTED_EVENT_TYPE),
        ],
    )
    async def test_invalid_fields_are_classified(
        self, mutation: dict[str, str], expected: DLQErrorType
    ) -> None:
        proc, pub, _ = _processor()
        payload = json.loads(_event("MSFT", "300", 1, event_id="bad-1").to_kafka_payload())
        payload.update(mutation)
        await proc._process_single_record(json.dumps(payload).encode(), b"MSFT")
        rec = DLQEvent.from_kafka_payload(pub.on("market.dlq")[0][1])
        assert rec.error_type == expected
        assert rec.event_id == "bad-1"
        assert isinstance(rec.original_payload, dict)
        assert rec.original_payload["symbol"] == "MSFT"
        assert rec.kafka_key() == "MSFT"

    async def test_missing_field_classified(self) -> None:
        proc, pub, _ = _processor()
        payload = json.loads(_event("MSFT", "300", 1).to_kafka_payload())
        del payload["provider_sequence"]
        await proc._process_single_record(json.dumps(payload).encode(), b"MSFT")
        rec = DLQEvent.from_kafka_payload(pub.on("market.dlq")[0][1])
        assert rec.error_type == DLQErrorType.MISSING_REQUIRED_FIELD

    async def test_good_events_continue_after_poison(self) -> None:
        proc, pub, repo = _processor()
        await proc._process_single_record(_event("AAPL", "100", 1).to_kafka_payload(), b"AAPL")
        await proc._process_single_record(b"\xff\xfe garbage", b"AAPL")
        res = await proc._process_single_record(
            _event("AAPL", "101", 2).to_kafka_payload(), b"AAPL"
        )
        assert res.status == ProcessingStatus.PROCESSED
        assert proc.metrics.events_processed == 2
        assert proc.metrics.dlq_events == 1
        assert len(pub.on("market.dlq")) == 1

    async def test_transient_processing_error_is_retried(self) -> None:
        proc, pub, _ = _processor()
        real = proc.statistics.update
        calls = {"n": 0}

        def flaky(symbol: str, price: Decimal, qty: Decimal) -> StatsSnapshot:
            calls["n"] += 1
            if calls["n"] < 3:
                raise RuntimeError("transient")
            return real(symbol, price, qty)

        proc.statistics.update = flaky  # type: ignore[method-assign, assignment]
        res = await proc._process_single_record(
            _event("AAPL", "100", 1).to_kafka_payload(), b"AAPL"
        )
        assert res.status == ProcessingStatus.PROCESSED
        assert proc.metrics.processing_errors == 2
        assert pub.on("market.dlq") == []

    async def test_persistent_processing_error_goes_to_dlq_after_retries(self) -> None:
        stats = StatisticsEngine(20, 10)

        def broken(symbol: str, price: Decimal, qty: Decimal) -> StatsSnapshot:
            raise ArithmeticError("boom")

        stats.update = broken  # type: ignore[method-assign, assignment]
        cfg = ProcessorConfig(max_processing_attempts=3, retry_backoff_seconds=0.0)
        pub = FakePublisher()
        proc = StreamProcessor(
            cfg, redis_repo=AsyncMock(spec=RedisStateRepository), publisher=pub, statistics=stats
        )
        res = await proc._process_single_record(
            _event("TSLA", "250", 1).to_kafka_payload(), b"TSLA", "market.ticks", 2, 99
        )
        assert res.status == ProcessingStatus.PROCESSING_ERROR
        rec = DLQEvent.from_kafka_payload(pub.on("market.dlq")[0][1])
        assert rec.error_type == DLQErrorType.PROCESSING_ERROR
        assert rec.retry_count == 3
        assert "boom" in rec.error_message
        assert proc.metrics.processing_errors == 3

    async def test_dlq_publish_failure_surfaces(self) -> None:
        proc, pub, _ = _processor()
        pub.fail_waits = True
        with pytest.raises(ConnectionError):
            await proc._process_single_record(b"[]", b"AAPL")


# ---------------------------------------------------------------------------
# MetricsState model
# ---------------------------------------------------------------------------


class TestMetricsState:
    def test_round_trip_with_nones(self) -> None:
        st = MetricsState(symbol="aapl", observations=0)
        back = MetricsState.from_redis_dict(st.to_redis_dict())
        assert back.symbol == "AAPL"
        assert back.z_score is None and back.volatility is None

    def test_round_trip_preserves_floats(self) -> None:
        st = MetricsState(
            symbol="NVDA",
            log_return=0.0123456789,
            rolling_mean=-1e-5,
            volatility=0.0049,
            z_score=4.37,
            rolling_volume=Decimal("1234.5"),
            observations=99,
        )
        raw = {k.encode(): v.encode() for k, v in st.to_redis_dict().items()}
        back = MetricsState.from_redis_dict(raw)
        assert back.log_return == st.log_return
        assert back.z_score == st.z_score
        assert back.rolling_volume == Decimal("1234.5")
