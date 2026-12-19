"""Stage 15 failure-mode tests against live Kafka (and a disposable Redis).

Scenarios (docs/failure-modes.md):
1. Processor crash (SIGKILL) -> Kafka retains events -> restart -> processing
   resumes from the last committed offset; uncommitted events are re-delivered
   (at-least-once) and the final materialized state is correct.
2. Redis outage -> write errors are counted, consumption continues -> Redis
   restored -> materialization resumes automatically.
3. Traffic burst -> consumer lag grows -> processor catches up to zero lag.

WebSocket disconnect/reconnect and poison-event isolation are covered in
test_feed_gateway_e2e.py and test_pipeline_e2e.py respectively.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path
from typing import cast

import pytest
import redis

from services.stream_processor.config import ProcessorConfig
from services.stream_processor.processor import StreamProcessor
from services.stream_processor.state import ProcessingResult
from shared.kafka import delete_topics, ensure_topics
from tests.integration.conftest import (
    KAFKA_BOOTSTRAP,
    REDIS_URL,
    make_event,
    publish_events,
    unique_symbol,
    wait_for_assignment,
    wait_until,
)

pytestmark = [pytest.mark.integration, pytest.mark.slow, pytest.mark.usefixtures("require_kafka")]

ROOT = Path(__file__).resolve().parents[2]
LOG_DIR = Path(os.getenv("FAILURE_TEST_LOG_DIR", "/tmp"))
REDIS_SERVER = shutil.which("redis-server") or "/opt/homebrew/bin/redis-server"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _start_redis(port: int) -> subprocess.Popen[bytes]:
    proc = subprocess.Popen(
        [REDIS_SERVER, "--port", str(port), "--save", "", "--appendonly", "no"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            if redis.Redis(port=port).ping():
                return proc
        except redis.ConnectionError:
            time.sleep(0.05)
    proc.kill()
    raise RuntimeError("redis-server did not start")


@pytest.fixture
def disposable_redis() -> Iterator[tuple[int, list[subprocess.Popen[bytes]]]]:
    if not os.path.exists(REDIS_SERVER):
        pytest.skip("redis-server binary not available for the outage test")
    port = _free_port()
    procs = [_start_redis(port)]
    yield port, procs
    for p in procs:
        if p.poll() is None:
            p.kill()
            p.wait()


# ---------------------------------------------------------------------------
# 1. Processor crash and restart
# ---------------------------------------------------------------------------


def _spawn_processor(group: str, extra_env: dict[str, str]) -> subprocess.Popen[bytes]:
    env = {
        **os.environ,
        "PROCESSOR_KAFKA_BOOTSTRAP_SERVERS": KAFKA_BOOTSTRAP,
        "PROCESSOR_CONSUMER_GROUP": group,
        "PROCESSOR_AUTO_OFFSET_RESET": "earliest",
        "PROCESSOR_REDIS_URL": REDIS_URL,
        "PROCESSOR_METRICS_ENABLED": "false",
        "PROCESSOR_LOG_LEVEL": "INFO",
        **extra_env,
    }
    log = open(LOG_DIR / f"{group}.log", "ab")  # noqa: SIM115 - closed with the process
    return subprocess.Popen(
        [sys.executable, "-m", "services.stream_processor"],
        cwd=ROOT,
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )


async def _committed_total(group: str) -> int:
    from aiokafka import TopicPartition
    from aiokafka.admin import AIOKafkaAdminClient

    admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
    await admin.start()
    try:
        offsets: dict[TopicPartition, object] = await admin.list_consumer_group_offsets(group)
    finally:
        await admin.close()
    return sum(
        int(getattr(v, "offset", 0)) for v in offsets.values() if getattr(v, "offset", -1) > 0
    )


async def test_processor_crash_resumes_with_at_least_once_delivery(
    disposable_redis: tuple[int, list[subprocess.Popen[bytes]]],
) -> None:
    port, _ = disposable_redis
    url = f"redis://127.0.0.1:{port}/0"
    sym = unique_symbol("K")
    group = f"failure-crash-{uuid.uuid4()}"
    # A scratch topic: with auto_offset_reset=earliest a fresh group would
    # otherwise replay all retained history of market.ticks first.
    topic = f"test.crash.{uuid.uuid4().hex[:8]}"
    await ensure_topics(KAFKA_BOOTSTRAP, [topic], partitions=6)
    r = redis.Redis(port=port, decode_responses=True)

    # Phase 1: a processor that commits rarely, so a crash leaves work uncommitted.
    first = _spawn_processor(
        group,
        {
            "PROCESSOR_REDIS_URL": url,
            "PROCESSOR_KAFKA_TOPIC": topic,
            "PROCESSOR_COMMIT_INTERVAL_RECORDS": "100000",
            "PROCESSOR_COMMIT_INTERVAL_SECONDS": "3600",
        },
    )
    try:
        await asyncio.sleep(3)  # join the group ("earliest" also covers a late join)
        await publish_events([make_event(sym, 100 + i, i) for i in range(1, 51)], topic=topic)
        assert await wait_until(lambda: r.hget(f"market:{sym}", "price") == "150", timeout=30)
    finally:
        first.send_signal(signal.SIGKILL)  # crash: no graceful commit
        first.wait()

    assert await _committed_total(group) == 0, "crashed processor must not have committed"

    # Kafka retains everything while no processor runs; produce more meanwhile.
    await publish_events([make_event(sym, 100 + i, i) for i in range(51, 61)], topic=topic)

    # Phase 2: restart in the same group. The dead member's session must expire
    # before the rebalance completes, so allow for the session timeout.
    started = time.monotonic()
    second = _spawn_processor(
        group,
        {
            "PROCESSOR_REDIS_URL": url,
            "PROCESSOR_KAFKA_TOPIC": topic,
            "PROCESSOR_COMMIT_INTERVAL_RECORDS": "10",
        },
    )
    try:
        assert await wait_until(lambda: r.hget(f"market:{sym}", "price") == "160", timeout=60)
        recovery_s = time.monotonic() - started
        # Fresh in-memory state + re-delivered events 1-50 + new 51-60: the
        # rolling window has scored event 60 against 58 trailing returns. Had
        # the uncommitted events been lost, it would have only 8.
        assert await wait_until(
            lambda: r.hget(f"metrics:{sym}", "observations") == "58", timeout=10
        )
        await asyncio.sleep(3)  # periodic commit interval
        assert await _committed_total(group) > 0
        print(f"\ncrash recovery: restart -> caught up in {recovery_s:.1f}s")
    finally:
        second.send_signal(signal.SIGTERM)
        second.wait(timeout=20)
        r.close()
        await delete_topics(KAFKA_BOOTSTRAP, [topic])
    assert second.returncode == 0


# ---------------------------------------------------------------------------
# 2. Redis outage
# ---------------------------------------------------------------------------


async def test_redis_outage_is_observable_and_recovers(
    disposable_redis: tuple[int, list[subprocess.Popen[bytes]]],
) -> None:
    port, procs = disposable_redis
    url = f"redis://127.0.0.1:{port}/0"
    sym = unique_symbol("O")
    results: list[ProcessingResult] = []
    cfg = ProcessorConfig(
        kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
        consumer_group=f"failure-redis-{uuid.uuid4()}",
        auto_offset_reset="latest",
        redis_url=url,
        commit_interval_records=10,
        metrics_enabled=False,
    )
    proc = StreamProcessor(
        cfg, on_result=lambda res: results.append(res) if res.symbol == sym else None
    )
    task = asyncio.create_task(proc.run())
    client = redis.Redis(port=port, decode_responses=True)
    try:
        await wait_for_assignment(proc)
        await publish_events([make_event(sym, 10, 1)])
        assert await wait_until(lambda: client.hget(f"market:{sym}", "price") == "10")

        # Outage.
        procs[0].kill()
        procs[0].wait()
        await publish_events([make_event(sym, 11 + i, 2 + i) for i in range(5)])
        assert await wait_until(lambda: len(results) >= 6, timeout=20)
        # Batched writes (ADR-021) record one error per failed flush, so the
        # count depends on how Kafka batched the 5 events; at least one.
        assert await wait_until(lambda: proc.metrics.redis_errors >= 1, timeout=10)
        assert proc.metrics.events_processed >= 6  # consumption never stopped

        # Recovery on the same port: next event refreshes the view.
        procs.append(_start_redis(port))
        await publish_events([make_event(sym, 99, 100)])
        assert await wait_until(lambda: client.hget(f"market:{sym}", "price") == "99", timeout=20)
        metrics = cast(dict[str, str], client.hgetall(f"metrics:{sym}"))
        assert metrics["symbol"] == sym
    finally:
        await proc.stop()
        await task
        client.close()


# ---------------------------------------------------------------------------
# 3. Traffic burst
# ---------------------------------------------------------------------------


@pytest.mark.usefixtures("require_redis")
async def test_burst_builds_lag_then_catches_up() -> None:
    from aiokafka import AIOKafkaProducer

    symbols = [unique_symbol("B") for _ in range(6)]
    burst = 50_000
    cfg = ProcessorConfig(
        kafka_bootstrap_servers=KAFKA_BOOTSTRAP,
        consumer_group=f"failure-burst-{uuid.uuid4()}",
        auto_offset_reset="latest",
        redis_url=REDIS_URL,
        metrics_enabled=False,
        redis_batch_writes=True,
    )
    seen = {"n": 0}
    wanted = set(symbols)

    def count(res: ProcessingResult) -> None:
        if res.symbol in wanted:
            seen["n"] += 1

    # Pre-serialize so the producer can outpace per-event processing.
    payloads = []
    for i in range(burst):
        sym = symbols[i % len(symbols)]
        ev = make_event(sym, str(Decimal(100) + Decimal(i % 50) / 10), i // len(symbols) + 1)
        payloads.append((sym.encode(), ev.to_kafka_payload()))

    proc = StreamProcessor(cfg, on_result=count)
    task = asyncio.create_task(proc.run())
    sent = {"n": 0}
    backlog: list[int] = []
    try:
        await wait_for_assignment(proc)

        async def sample() -> None:
            while seen["n"] < burst:
                backlog.append(sent["n"] - seen["n"])
                await asyncio.sleep(0.05)

        sampler = asyncio.create_task(sample())
        producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, linger_ms=20)
        await producer.start()
        started = time.monotonic()
        for key, value in payloads:
            await producer.send("market.ticks", key=key, value=value)
            sent["n"] += 1
        await producer.flush()
        produced_in = time.monotonic() - started
        await producer.stop()

        assert await wait_until(lambda: seen["n"] >= burst, timeout=120, interval=0.05)
        drained_in = time.monotonic() - started
        await sampler
        assert seen["n"] == burst
        assert await wait_until(lambda: proc.metrics.consumer_lag == 0, timeout=10)
        peak = max(backlog)
        print(
            f"\nburst={burst} produced_in={produced_in:.2f}s drained_in={drained_in:.2f}s "
            f"peak_backlog={peak} catch_up_after_last_send={drained_in - produced_in:.2f}s "
            f"throughput={burst / drained_in:,.0f} ev/s"
        )
        assert peak > 0, "burst should have created an observable backlog"
    finally:
        await proc.stop()
        await task
