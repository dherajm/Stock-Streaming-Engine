"""Kafka Stream Processor consuming market.ticks in group market-processor.

Per record (docs/architecture.md §8, §19):

1. Decode + validate. Permanent failures -> ``market.dlq`` (Stage 9).
2. Duplicate / out-of-order detection (Stage 5, ADR-016).
3. Rolling statistics and z-score (Stage 7) — retried on unexpected errors,
   then routed to the DLQ as ``PROCESSING_ERROR``.
4. Signal generation (Stage 8) -> ``market.signals`` (key = symbol).
5. Materialize ``market:``, ``metrics:`` and ``signal:`` state in Redis
   (Stage 6). Redis failures are observable but never stop consumption
   (ADR-017).

Offsets are committed manually after records are handled and after pending
Kafka publishes are flushed, giving at-least-once semantics (ADR-004).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any

from aiokafka import AIOKafkaConsumer
from redis.exceptions import RedisError

from services.stream_processor import metrics as prom
from services.stream_processor.config import ProcessorConfig
from services.stream_processor.signals import SignalGenerator
from services.stream_processor.state import (
    ProcessingResult,
    ProcessingStatus,
    StateStore,
)
from services.stream_processor.statistics import StatisticsEngine, StatsSnapshot
from shared.kafka import KafkaPublisher, Publisher
from shared.models import (
    DLQErrorType,
    DLQEvent,
    MarketEvent,
    MarketState,
    MetricsState,
    SignalEvent,
)
from shared.repository import RedisStateRepository
from shared.validation import decode_market_event

logger = logging.getLogger(__name__)

SOURCE_NAME = "stream-processor"


@dataclass
class ProcessorMetrics:
    """In-process telemetry counters (mirrored to Prometheus)."""

    events_consumed: int = 0
    events_processed: int = 0
    duplicates_detected: int = 0
    out_of_order_detected: int = 0
    validation_errors: int = 0
    processing_errors: int = 0
    redis_errors: int = 0
    signals_generated: int = 0
    dlq_events: int = 0
    kafka_publish_errors: int = 0
    consumer_lag: int = 0
    assigned_partitions: list[int] = field(default_factory=list)


@dataclass
class _PendingWrites:
    """Latest Redis state per symbol accumulated within one poll batch."""

    market: dict[str, MarketState] = field(default_factory=dict)
    metrics: dict[str, MetricsState] = field(default_factory=dict)
    signals: list[SignalEvent] = field(default_factory=list)

    def clear(self) -> None:
        self.market.clear()
        self.metrics.clear()
        self.signals.clear()


class StreamProcessor:
    """Stateful stream processor consuming market.ticks."""

    def __init__(
        self,
        config: ProcessorConfig,
        state_store: StateStore | None = None,
        redis_repo: RedisStateRepository | None = None,
        on_result: Callable[[ProcessingResult], None] | None = None,
        publisher: Publisher | None = None,
        statistics: StatisticsEngine | None = None,
    ) -> None:
        self._config = config
        self._state_store = state_store or StateStore(config.duplicate_history_size)
        self._statistics = statistics or StatisticsEngine(
            config.stat_window_size, config.stat_min_observations
        )
        self._signals = SignalGenerator(config.volatility_threshold)

        if redis_repo is not None:
            self._redis_repo: RedisStateRepository | None = redis_repo
        elif config.redis_enabled:
            self._redis_repo = RedisStateRepository(config.redis_url)
        else:
            self._redis_repo = None

        if publisher is not None:
            self._publisher: Publisher | None = publisher
        elif config.kafka_publish_enabled:
            self._publisher = KafkaPublisher(
                config.kafka_bootstrap_servers,
                client_id="stream-processor",
                on_error=self._on_publish_error,
            )
        else:
            self._publisher = None

        self._on_result = on_result
        self._metrics = ProcessorMetrics()
        self._consumer: AIOKafkaConsumer | None = None
        self._running = False
        self._stop_event = asyncio.Event()
        self._uncommitted_records = 0
        self._last_commit_time = time.time()
        self._last_lag_check = 0.0
        self._pending = _PendingWrites()

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def metrics(self) -> ProcessorMetrics:
        if self._consumer is not None:
            self._metrics.assigned_partitions = sorted(
                tp.partition for tp in self._consumer.assignment()
            )
        return self._metrics

    @property
    def state_store(self) -> StateStore:
        return self._state_store

    @property
    def statistics(self) -> StatisticsEngine:
        return self._statistics

    @property
    def redis_repo(self) -> RedisStateRepository | None:
        return self._redis_repo

    @property
    def is_running(self) -> bool:
        return self._running

    def _on_publish_error(self, _exc: Exception) -> None:
        self._metrics.kafka_publish_errors += 1
        prom.KAFKA_PUBLISH_ERRORS.inc()

    # ------------------------------------------------------------------
    # Per-record processing
    # ------------------------------------------------------------------

    async def _process_single_record(
        self,
        raw_value: bytes,
        raw_key: bytes | None,
        topic: str | None = None,
        partition: int = 0,
        offset: int = 0,
    ) -> ProcessingResult:
        """Handle one Kafka record end to end and return its outcome."""
        started = time.perf_counter()
        now = datetime.now(UTC)
        symbol_hint = raw_key.decode("utf-8", errors="replace") if raw_key else "UNKNOWN"
        topic = topic or self._config.kafka_topic

        event, failure = decode_market_event(raw_value)
        if failure is not None:
            self._metrics.validation_errors += 1
            prom.INVALID_EVENTS.labels(failure.error_type.value).inc()
            logger.warning(
                "Invalid payload at %s[%d]@%d (key=%s, %s): routing to DLQ",
                topic,
                partition,
                offset,
                symbol_hint,
                failure.error_type.value,
            )
            await self._send_to_dlq(
                DLQEvent(
                    event_id=failure.event_id,
                    original_topic=topic,
                    original_partition=partition,
                    original_offset=offset,
                    error_type=failure.error_type,
                    error_message=failure.error_message[:2000],
                    retry_count=1,  # permanent: a single attempt, no retries
                    failed_at=datetime.now(UTC),
                    source=SOURCE_NAME,
                    original_payload=failure.payload,
                ),
                fallback_key=symbol_hint,
            )
            return ProcessingResult(
                status=ProcessingStatus.INVALID_PAYLOAD,
                symbol=symbol_hint,
                error_message=failure.error_message,
                processed_at=now,
                dlq_error_type=failure.error_type.value,
            )

        assert event is not None
        self._metrics.events_consumed += 1
        prom.EVENTS_CONSUMED.inc()

        try:
            result = self._state_store.process_event(event)
        except Exception as exc:  # defensive: state transitions are pure and atomic
            return await self._fail_processing(event, exc, 1, topic, partition, offset, raw_value)

        if result.status == ProcessingStatus.DUPLICATE:
            self._metrics.duplicates_detected += 1
            prom.DUPLICATES.inc()
            return result
        if result.status == ProcessingStatus.OUT_OF_ORDER:
            self._metrics.out_of_order_detected += 1
            prom.OUT_OF_ORDER.inc()
            return result

        # Accepted event: statistics + signal, with bounded retries.
        analysed = await self._analyse_with_retries(event)
        if isinstance(analysed, BaseException):
            return await self._fail_processing(
                event,
                analysed,
                self._config.max_processing_attempts,
                topic,
                partition,
                offset,
                raw_value,
            )
        stats, signal = analysed

        self._metrics.events_processed += 1
        prom.EVENTS_PROCESSED.inc()
        prom.PIPELINE_LATENCY.observe(max(0.0, (now - event.ingest_time).total_seconds()))

        if signal is not None:
            self._metrics.signals_generated += 1
            prom.SIGNALS.labels(signal.symbol).inc()
            logger.info(
                "VOLATILITY_SPIKE %s z=%.2f return=%.6f price=%s",
                signal.symbol,
                signal.z_score,
                signal.log_return,
                signal.price,
            )
            if self._publisher is not None:
                await self._publisher.send(
                    self._config.signals_topic,
                    signal.kafka_key().encode("utf-8"),
                    signal.to_kafka_payload(),
                )

        prom.PROCESSING_LATENCY.observe(time.perf_counter() - started)

        result = replace(result, stats=stats, signal=signal)
        await self._materialize(result, now)
        return result

    async def _analyse_with_retries(
        self, event: MarketEvent
    ) -> tuple[StatsSnapshot, SignalEvent | None] | BaseException:
        """Run statistics + signal evaluation, retrying unexpected exceptions."""
        last_exc: BaseException | None = None
        for attempt in range(1, self._config.max_processing_attempts + 1):
            try:
                stats = self._statistics.update(event.symbol, event.price, event.quantity)
                return stats, self._signals.evaluate(event, stats)
            except Exception as exc:
                last_exc = exc
                self._metrics.processing_errors += 1
                prom.PROCESSING_ERRORS.inc()
                logger.warning(
                    "Processing attempt %d/%d failed for %s (%s): %s",
                    attempt,
                    self._config.max_processing_attempts,
                    event.event_id,
                    type(exc).__name__,
                    exc,
                )
                if attempt < self._config.max_processing_attempts:
                    await asyncio.sleep(self._config.retry_backoff_seconds * (2 ** (attempt - 1)))
        assert last_exc is not None
        return last_exc

    async def _fail_processing(
        self,
        event: MarketEvent,
        exc: BaseException,
        attempts: int,
        topic: str,
        partition: int,
        offset: int,
        raw_value: bytes,
    ) -> ProcessingResult:
        logger.error("Event %s exhausted %d attempt(s): %s", event.event_id, attempts, exc)
        payload: dict[str, Any] | str
        try:
            payload = event.model_dump(mode="json")
        except Exception:  # pragma: no cover - extremely defensive
            payload = raw_value.decode("utf-8", errors="replace")
        await self._send_to_dlq(
            DLQEvent(
                event_id=event.event_id,
                original_topic=topic,
                original_partition=partition,
                original_offset=offset,
                error_type=DLQErrorType.PROCESSING_ERROR,
                error_message=f"{type(exc).__name__}: {exc}"[:2000],
                retry_count=attempts,
                failed_at=datetime.now(UTC),
                source=SOURCE_NAME,
                original_payload=payload,
            ),
            fallback_key=event.symbol,
        )
        return ProcessingResult(
            status=ProcessingStatus.PROCESSING_ERROR,
            symbol=event.symbol,
            event=event,
            error_message=str(exc),
            dlq_error_type=DLQErrorType.PROCESSING_ERROR.value,
        )

    async def _send_to_dlq(self, dlq: DLQEvent, fallback_key: str) -> None:
        """Publish a DLQ record and wait for the ack.

        A DLQ publish failure is *not* swallowed: offsets for this record are
        not yet committed, so a crash/restart re-delivers it (at-least-once).
        """
        self._metrics.dlq_events += 1
        prom.DLQ_EVENTS.labels(dlq.error_type.value).inc()
        if self._publisher is None:
            logger.warning("Kafka publishing disabled; DLQ record %s not published", dlq.dlq_id)
            return
        await self._publisher.send_and_wait(
            self._config.dlq_topic,
            dlq.kafka_key(fallback=fallback_key).encode("utf-8"),
            dlq.to_kafka_payload(),
        )

    # ------------------------------------------------------------------
    # Redis materialization
    # ------------------------------------------------------------------

    def _build_states(
        self, result: ProcessingResult, now: datetime
    ) -> tuple[MarketState, MetricsState | None]:
        assert result.event is not None
        market = MarketState(
            symbol=result.symbol,
            price=result.event.price,
            quantity=result.event.quantity,
            change_pct=result.change_pct,
            event_time=result.event.event_time,
            updated_at=now,
        )
        metrics: MetricsState | None = None
        if result.stats is not None:
            s = result.stats
            metrics = MetricsState(
                symbol=result.symbol,
                log_return=s.log_return,
                rolling_mean=s.rolling_mean,
                volatility=s.rolling_volatility,
                z_score=s.z_score,
                rolling_volume=s.rolling_volume,
                observations=s.observations,
                window_size=self._statistics.window_size,
                updated_at=now,
            )
        return market, metrics

    async def _materialize(self, result: ProcessingResult, now: datetime) -> None:
        if self._redis_repo is None or result.event is None:
            return
        market, metrics = self._build_states(result, now)

        if self._config.redis_batch_writes:
            self._pending.market[market.symbol] = market
            if metrics is not None:
                self._pending.metrics[metrics.symbol] = metrics
            if result.signal is not None:
                self._pending.signals.append(result.signal)
            return

        started = time.perf_counter()
        try:
            await self._redis_repo.set_market_state(market)
            if metrics is not None:
                await self._redis_repo.set_metrics_state(metrics)
            if result.signal is not None:
                await self._redis_repo.set_signal(result.signal)
            prom.REDIS_LATENCY.observe(time.perf_counter() - started)
        except (RedisError, OSError, RuntimeError) as exc:
            self._record_redis_error(result.symbol, exc)

    async def _flush_pending_writes(self) -> None:
        if self._redis_repo is None:
            self._pending.clear()
            return
        p = self._pending
        if not p.market and not p.metrics and not p.signals:
            return
        started = time.perf_counter()
        try:
            await self._redis_repo.write_batch(
                list(p.market.values()), list(p.metrics.values()), list(p.signals)
            )
            prom.REDIS_LATENCY.observe(time.perf_counter() - started)
        except (RedisError, OSError, RuntimeError) as exc:
            self._record_redis_error(f"batch of {len(p.market)} symbols", exc)
        finally:
            p.clear()

    def _record_redis_error(self, what: str, exc: BaseException) -> None:
        self._metrics.redis_errors += 1
        prom.REDIS_ERRORS.inc()
        logger.warning("Failed to materialize state to Redis for %s: %s", what, exc)

    # ------------------------------------------------------------------
    # Offsets and lag
    # ------------------------------------------------------------------

    async def _commit_offsets(self) -> None:
        """Flush pending publishes, then commit consumer offsets."""
        if self._consumer is None or self._uncommitted_records == 0:
            return
        if self._publisher is not None:
            await self._publisher.flush()
        try:
            await self._consumer.commit()
            self._uncommitted_records = 0
            self._last_commit_time = time.time()
        except Exception as exc:  # aiokafka raises several commit-time error types
            logger.warning("Error committing Kafka offsets (will retry): %s", exc)

    async def _update_lag(self) -> None:
        if self._consumer is None:
            return
        now = time.monotonic()
        if now - self._last_lag_check < 1.0:
            return
        self._last_lag_check = now
        total = 0
        assignment = self._consumer.assignment()
        prom.ASSIGNED_PARTITIONS.set(len(assignment))
        for tp in assignment:
            highwater = self._consumer.highwater(tp)
            if highwater is None:
                continue
            try:
                position = await self._consumer.position(tp)
            except Exception as exc:  # partition may be revoked mid-check
                logger.debug("Lag check skipped for %s: %s", tp, exc)
                continue
            lag = max(0, highwater - position)
            total += lag
            prom.CONSUMER_LAG.labels(str(tp.partition)).set(lag)
        self._metrics.consumer_lag = total

    # ------------------------------------------------------------------
    # Main loop
    # ------------------------------------------------------------------

    async def run(self) -> None:
        """Start the consumer and process until :meth:`stop` is called."""
        self._stop_event.clear()
        self._running = True
        logger.info(
            "Starting StreamProcessor: bootstrap=%s topic=%s group=%s window=%d threshold=%.2f",
            self._config.kafka_bootstrap_servers,
            self._config.kafka_topic,
            self._config.consumer_group,
            self._config.stat_window_size,
            self._config.volatility_threshold,
        )

        if self._redis_repo is not None:
            await self._redis_repo.connect()
        if self._publisher is not None:
            await self._publisher.start()

        self._consumer = AIOKafkaConsumer(
            self._config.kafka_topic,
            bootstrap_servers=self._config.kafka_bootstrap_servers,
            group_id=self._config.consumer_group,
            auto_offset_reset=self._config.auto_offset_reset,
            enable_auto_commit=self._config.enable_auto_commit,
            max_poll_records=self._config.max_poll_records,
        )
        await self._consumer.start()
        logger.info("StreamProcessor consumer started.")

        try:
            while not self._stop_event.is_set():
                try:
                    batch = await self._consumer.getmany(
                        timeout_ms=200, max_records=self._config.max_poll_records
                    )
                except Exception as exc:
                    if self._stop_event.is_set():
                        break
                    logger.warning("Error polling Kafka consumer: %s", exc)
                    await asyncio.sleep(0.5)
                    continue

                for tp, records in batch.items():
                    for record in records:
                        result = await self._process_single_record(
                            record.value, record.key, tp.topic, tp.partition, record.offset
                        )
                        self._uncommitted_records += 1
                        if self._on_result is not None:
                            try:
                                self._on_result(result)
                            except Exception as exc:
                                logger.exception("Error in on_result callback: %s", exc)

                await self._flush_pending_writes()

                now_sec = time.time()
                if self._uncommitted_records >= self._config.commit_interval_records or (
                    self._uncommitted_records > 0
                    and now_sec - self._last_commit_time >= self._config.commit_interval_seconds
                ):
                    await self._commit_offsets()
                await self._update_lag()
        finally:
            self._running = False
            logger.info("Stopping StreamProcessor...")
            try:
                await self._flush_pending_writes()
                await self._commit_offsets()
            finally:
                if self._consumer is not None:
                    try:
                        await self._consumer.stop()
                    except Exception as exc:
                        logger.warning("Error stopping Kafka consumer: %s", exc)
                    self._consumer = None
                if self._publisher is not None:
                    try:
                        await self._publisher.stop()
                    except Exception as exc:
                        logger.warning("Error stopping Kafka publisher: %s", exc)
                if self._redis_repo is not None:
                    try:
                        await self._redis_repo.close()
                    except Exception as exc:
                        logger.warning("Error closing Redis repository: %s", exc)
            logger.info("StreamProcessor stopped cleanly.")

    async def stop(self) -> None:
        """Signal the processor loop to stop."""
        logger.info("Signaling StreamProcessor to stop...")
        self._stop_event.set()
