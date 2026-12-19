#!/usr/bin/env python3
"""Stage 16 load test: Kafka -> Stream Processor -> Redis at fixed target rates.

For each target rate the harness:

1. starts N real Stream Processor processes in a fresh consumer group
   (metrics enabled on distinct ports);
2. drives a dedicated ``load.ticks`` topic (6 partitions, created on demand,
   so benchmark traffic never lands in ``market.ticks``) from M producer
   processes at the target rate for ``warmup + duration`` seconds,
   stamping ``ingest_time`` at send time;
3. scrapes each processor's Prometheus endpoint once per second
   (throughput, consumer lag) and samples CPU / RSS with ``ps``;
4. computes p50/p95/p99 of ``pipeline_ingest_to_processed_seconds`` and Redis
   write latency from histogram *deltas over the steady-state window only*
   (warm-up excluded), using the same linear interpolation as Prometheus'
   ``histogram_quantile``;
5. waits for the backlog to drain and records the drain time.

Percentiles are therefore bucket-interpolated (bucket edges are listed in
shared/observability.py), not exact order statistics.

Example::

    python load-tests/run_load_test.py --rates 1000,10000,50000,100000 \\
        --duration 30 --warmup 5 --processors 1 --label baseline

Requires Kafka and Redis (``make infra-up`` or native equivalents). Signals
and DLQ records go to ``load.signals`` / ``load.dlq`` so the API and the live
dashboard are unaffected; synthetic symbols are ``LD00``..``LD15``.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing as mp
import os
import platform
import subprocess
import sys
import time
import urllib.request
import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from prometheus_client.parser import text_string_to_metric_families

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
TOPIC = os.getenv("LOAD_TEST_TOPIC", "load.ticks")
SIGNALS_TOPIC = os.getenv("LOAD_TEST_SIGNALS_TOPIC", "load.signals")
DLQ_TOPIC = os.getenv("LOAD_TEST_DLQ_TOPIC", "load.dlq")
PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "6"))
SYMBOLS = [f"LD{i:02d}" for i in range(16)]
BASE_METRICS_PORT = 9310

# ---------------------------------------------------------------------------
# Producer processes
# ---------------------------------------------------------------------------

_TEMPLATE = (
    '{{"schema_version":1,"event_id":"{eid}","symbol":"{sym}","exchange":"LOAD",'
    '"event_type":"TRADE","price":"{price}","quantity":"{qty}",'
    '"event_time":"{ts}","ingest_time":"{ts}","provider_sequence":{seq},'
    '"source":"load-test","currency":"USD"}}'
)


def _producer_main(
    idx: int, symbols: list[str], rate: float, seconds: float, sent: Any, done: Any
) -> None:
    asyncio.run(_produce(idx, symbols, rate, seconds, sent, done))


async def _produce(
    idx: int, symbols: list[str], rate: float, seconds: float, sent: Any, done: Any
) -> None:
    from aiokafka import AIOKafkaProducer

    producer = AIOKafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        linger_ms=5,
        max_batch_size=256 * 1024,
        acks=1,
        client_id=f"load-producer-{idx}",
    )
    await producer.start()
    seqs = dict.fromkeys(symbols, 0)
    prefix = uuid.uuid4().hex[:8]
    tick = 0.005
    per_tick = rate * tick
    carry = 0.0
    n = 0
    start = time.perf_counter()
    next_tick = start
    try:
        while True:
            now = time.perf_counter()
            if now - start >= seconds:
                break
            carry += per_tick
            k = int(carry)
            carry -= k
            ts = datetime.now(UTC).isoformat().replace("+00:00", "Z")
            for _ in range(k):
                sym = symbols[n % len(symbols)]
                seqs[sym] += 1
                seq = seqs[sym]
                # Smooth oscillation with an occasional jump -> some signals.
                price = 100 + abs(seq % 80 - 40) * 0.01 + (0.8 if seq % 997 == 0 else 0.0)
                value = _TEMPLATE.format(
                    eid=f"{prefix}-{n}",
                    sym=sym,
                    price=f"{price:.4f}",
                    qty=10 + seq % 90,
                    ts=ts,
                    seq=seq,
                ).encode()
                await producer.send(TOPIC, value=value, key=sym.encode())
                n += 1
            with sent.get_lock():
                sent.value += k
            next_tick += tick
            delay = next_tick - time.perf_counter()
            if delay > 0:
                await asyncio.sleep(delay)
            elif delay < -0.5:
                next_tick = time.perf_counter()  # producer is saturated; do not burst-catch-up
        await producer.flush()
    finally:
        await producer.stop()
        with done.get_lock():
            done.value += 1


# ---------------------------------------------------------------------------
# Metrics helpers
# ---------------------------------------------------------------------------


def scrape(port: int) -> dict[str, Any]:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=2) as resp:
        text = resp.read().decode()
    out: dict[str, Any] = {"counters": {}, "gauges": {}, "hist": {}}
    for fam in text_string_to_metric_families(text):
        for s in fam.samples:
            if s.name.endswith("_bucket"):
                out["hist"].setdefault(s.name[: -len("_bucket")], {})[float(s.labels["le"])] = (
                    s.value
                )
            elif fam.type == "counter" and s.name.endswith("_total"):
                out["counters"][s.name] = out["counters"].get(s.name, 0.0) + s.value
            elif fam.type == "gauge":
                out["gauges"][s.name] = out["gauges"].get(s.name, 0.0) + s.value
    return out


def merge(scrapes: list[dict[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {"counters": {}, "gauges": {}, "hist": {}}
    for sc in scrapes:
        for k, v in sc["counters"].items():
            out["counters"][k] = out["counters"].get(k, 0.0) + v
        for k, v in sc["gauges"].items():
            out["gauges"][k] = out["gauges"].get(k, 0.0) + v
        for name, buckets in sc["hist"].items():
            dst = out["hist"].setdefault(name, {})
            for le, v in buckets.items():
                dst[le] = dst.get(le, 0.0) + v
    return out


def quantile(q: float, before: dict[float, float], after: dict[float, float]) -> float | None:
    """Prometheus-style histogram_quantile over the delta of two cumulative scrapes."""
    edges = sorted(after)
    delta = [(le, after[le] - before.get(le, 0.0)) for le in edges]
    total = delta[-1][1] if delta else 0.0
    if total <= 0:
        return None
    rank = q * total
    prev_le, prev_count = 0.0, 0.0
    for le, count in delta:
        if count >= rank:
            if le == float("inf"):
                return prev_le
            if count == prev_count:
                return le
            return prev_le + (le - prev_le) * (rank - prev_count) / (count - prev_count)
        prev_le, prev_count = le, count
    return prev_le


def ps_sample(pids: list[int]) -> tuple[float, float]:
    """Return (sum %CPU, sum RSS MiB) for the given processes."""
    try:
        out = subprocess.run(
            ["ps", "-o", "%cpu=,rss=", "-p", ",".join(map(str, pids))],
            capture_output=True,
            text=True,
            check=False,
        ).stdout
    except OSError:
        return 0.0, 0.0
    cpu = rss = 0.0
    for line in out.strip().splitlines():
        parts = line.split()
        if len(parts) == 2:
            cpu += float(parts[0])
            rss += float(parts[1]) / 1024
    return cpu, rss


# ---------------------------------------------------------------------------
# One load level
# ---------------------------------------------------------------------------


@dataclass
class LevelResult:
    target_rate: int
    processors: int
    producers: int
    batch_writes: bool
    duration_s: float
    produced: int = 0
    produced_rate: float = 0.0
    processed_rate_steady: float = 0.0
    latency_p50_ms: float | None = None
    latency_p95_ms: float | None = None
    latency_p99_ms: float | None = None
    redis_p50_ms: float | None = None
    redis_p99_ms: float | None = None
    record_p99_ms: float | None = None
    peak_lag: int = 0
    end_lag: int = 0
    drain_s: float | None = None
    cpu_pct_avg: float = 0.0
    cpu_pct_max: float = 0.0
    rss_mib_max: float = 0.0
    redis_errors: int = 0
    dlq_events: int = 0
    invalid_events: int = 0
    signals: int = 0
    error_rate: float = 0.0
    notes: list[str] = field(default_factory=list)


def _spawn_processors(
    n: int, group: str, batch_writes: bool, extra: dict[str, str]
) -> list[subprocess.Popen[bytes]]:
    procs = []
    for i in range(n):
        env = {
            **os.environ,
            "PROCESSOR_KAFKA_BOOTSTRAP_SERVERS": BOOTSTRAP,
            "PROCESSOR_REDIS_URL": REDIS_URL,
            "PROCESSOR_CONSUMER_GROUP": group,
            "PROCESSOR_KAFKA_TOPIC": TOPIC,
            "PROCESSOR_SIGNALS_TOPIC": SIGNALS_TOPIC,
            "PROCESSOR_DLQ_TOPIC": DLQ_TOPIC,
            "PROCESSOR_AUTO_OFFSET_RESET": "latest",
            "PROCESSOR_METRICS_PORT": str(BASE_METRICS_PORT + i),
            "PROCESSOR_REDIS_BATCH_WRITES": "true" if batch_writes else "false",
            "PROCESSOR_LOG_LEVEL": "WARNING",
            **extra,
        }
        procs.append(
            subprocess.Popen(
                [sys.executable, "-m", "services.stream_processor"],
                cwd=ROOT,
                env=env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        )
    return procs


def _wait_ready(ports: list[int], partitions: int = 6, timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            m = merge([scrape(p) for p in ports])
            if m["gauges"].get("processor_assigned_partitions", 0) >= partitions:
                time.sleep(1.0)
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise TimeoutError("processors did not receive all partitions")


def run_level(rate: int, args: argparse.Namespace) -> LevelResult:
    n_proc = args.processors
    producers = args.producers or max(1, min(8, -(-rate // 25_000)))
    res = LevelResult(rate, n_proc, producers, args.batch_writes, args.duration)
    group = f"load-{args.label}-{rate}-{uuid.uuid4().hex[:6]}"
    ports = [BASE_METRICS_PORT + i for i in range(n_proc)]
    procs = _spawn_processors(n_proc, group, args.batch_writes, {})
    try:
        _wait_ready(ports, PARTITIONS)
        sent = mp.Value("q", 0)
        done = mp.Value("i", 0)
        total = args.warmup + args.duration
        share = [SYMBOLS[i::producers] for i in range(producers)]
        workers = [
            mp.Process(
                target=_producer_main, args=(i, share[i], rate / producers, total, sent, done)
            )
            for i in range(producers)
        ]
        t0 = time.monotonic()
        for w in workers:
            w.start()

        baseline_counter = merge([scrape(p) for p in ports])["counters"].get(
            "processor_events_processed_total", 0.0
        )
        steady_before: dict[str, Any] | None = None
        steady_t0 = 0.0
        cpu_samples: list[float] = []
        pids = [p.pid for p in procs]
        while done.value < producers:
            time.sleep(1.0)
            m = merge([scrape(p) for p in ports])
            lag = int(m["gauges"].get("processor_consumer_lag", 0))
            res.peak_lag = max(res.peak_lag, lag)
            cpu, rss = ps_sample(pids)
            elapsed = time.monotonic() - t0
            if steady_before is None and elapsed >= args.warmup:
                steady_before, steady_t0 = m, time.monotonic()
            if steady_before is not None:
                cpu_samples.append(cpu)
                res.rss_mib_max = max(res.rss_mib_max, rss)
            if args.verbose:
                print(f"  t={elapsed:5.1f}s sent={sent.value:>9,} lag={lag:>8,} cpu={cpu:5.1f}%")
        produce_end = time.monotonic()
        steady_after = merge([scrape(p) for p in ports])
        for w in workers:
            w.join()

        res.produced = int(sent.value)
        res.produced_rate = res.produced / (produce_end - t0)
        assert steady_before is not None
        window = produce_end - steady_t0
        c0, c1 = steady_before["counters"], steady_after["counters"]
        res.processed_rate_steady = (
            c1.get("processor_events_processed_total", 0)
            - c0.get("processor_events_processed_total", 0)
        ) / window
        h0, h1 = steady_before["hist"], steady_after["hist"]
        lat = "pipeline_ingest_to_processed_seconds"
        for q, attr in (
            (0.5, "latency_p50_ms"),
            (0.95, "latency_p95_ms"),
            (0.99, "latency_p99_ms"),
        ):
            v = quantile(q, h0.get(lat, {}), h1.get(lat, {}))
            setattr(res, attr, round(v * 1000, 3) if v is not None else None)
        rl = "processor_redis_write_seconds"
        for q, attr in ((0.5, "redis_p50_ms"), (0.99, "redis_p99_ms")):
            v = quantile(q, h0.get(rl, {}), h1.get(rl, {}))
            setattr(res, attr, round(v * 1000, 3) if v is not None else None)
        v = quantile(
            0.99,
            h0.get("processor_record_processing_seconds", {}),
            h1.get("processor_record_processing_seconds", {}),
        )
        res.record_p99_ms = round(v * 1000, 3) if v is not None else None
        res.cpu_pct_avg = round(sum(cpu_samples) / max(1, len(cpu_samples)), 1)
        res.cpu_pct_max = round(max(cpu_samples, default=0.0), 1)
        res.rss_mib_max = round(res.rss_mib_max, 1)

        # Drain: wait until every produced event was processed.
        drain_t0 = time.monotonic()
        while True:
            m = merge([scrape(p) for p in ports])
            processed = m["counters"].get("processor_events_processed_total", 0) - baseline_counter
            if processed >= res.produced:
                res.drain_s = round(time.monotonic() - drain_t0, 2)
                break
            if time.monotonic() - drain_t0 > args.drain_timeout:
                res.end_lag = int(res.produced - processed)
                res.notes.append(f"backlog of {res.end_lag:,} not drained in {args.drain_timeout}s")
                break
            time.sleep(0.5)
        final = merge([scrape(p) for p in ports])["counters"]
        res.redis_errors = int(final.get("processor_redis_errors_total", 0))
        res.dlq_events = int(final.get("processor_dlq_events_total", 0))
        res.invalid_events = int(final.get("processor_invalid_events_total", 0))
        res.signals = int(final.get("processor_signals_total", 0))
        errors = res.redis_errors + int(final.get("processor_processing_errors_total", 0))
        res.error_rate = round(errors / max(1, res.produced), 6)
        if res.produced_rate < rate * 0.95:
            res.notes.append(
                f"load generator reached only {res.produced_rate:,.0f}/s of {rate:,}/s target"
            )
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()
    return res


def environment() -> dict[str, Any]:
    def sh(cmd: list[str]) -> str:
        try:
            return subprocess.run(cmd, capture_output=True, text=True, check=False).stdout.strip()
        except OSError:
            return "n/a"

    info: dict[str, Any] = {
        "timestamp": datetime.now(UTC).isoformat(),
        "os": f"{platform.system()} {platform.release()} ({platform.platform()})",
        "python": platform.python_version(),
        "cpu_count": os.cpu_count(),
    }
    if sys.platform == "darwin":
        info["cpu"] = sh(["sysctl", "-n", "machdep.cpu.brand_string"])
        info["ram_gib"] = round(int(sh(["sysctl", "-n", "hw.memsize"]) or 0) / 2**30, 1)
    info["docker"] = sh(["docker", "--version"]) or "not used"
    info["kafka"] = os.getenv("LOADTEST_KAFKA_DESC", "single broker, KRaft, 6 partitions, RF=1")
    info["redis"] = os.getenv("LOADTEST_REDIS_DESC", "single instance, no persistence")
    return info


def cleanup_redis() -> None:
    import redis

    r = redis.Redis.from_url(REDIS_URL)
    try:
        keys = [f"{ns}:{s}" for s in SYMBOLS for ns in ("market", "metrics", "signal")]
        r.delete(*keys)
    finally:
        r.close()


def main() -> int:
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--rates", default="1000,10000,50000,100000")
    ap.add_argument("--duration", type=float, default=30.0, help="steady-state seconds")
    ap.add_argument("--warmup", type=float, default=5.0)
    ap.add_argument("--processors", type=int, default=1)
    ap.add_argument("--producers", type=int, default=0, help="0 = auto (1 per 25k/s)")
    ap.add_argument(
        "--batch-writes",
        type=lambda s: s.lower() in ("1", "true", "yes"),
        default=True,
        help="PROCESSOR_REDIS_BATCH_WRITES for the processors (true/false)",
    )
    ap.add_argument("--drain-timeout", type=float, default=90.0)
    ap.add_argument("--label", default="run")
    ap.add_argument("--out", default="")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    from shared.kafka import ensure_topics

    created = asyncio.run(ensure_topics(BOOTSTRAP, [TOPIC, SIGNALS_TOPIC, DLQ_TOPIC], PARTITIONS))
    if created:
        print(f"created topics: {', '.join(created)}")
        time.sleep(2.0)  # let metadata propagate before consumers join

    results = []
    env = environment()
    print(json.dumps(env, indent=2))
    for rate in (int(r) for r in args.rates.split(",")):
        print(f"\n=== {args.label}: target {rate:,} ev/s, {args.processors} processor(s) ===")
        r = run_level(rate, args)
        results.append(r)
        print(json.dumps(asdict(r), indent=2))
    cleanup_redis()

    out = Path(args.out or ROOT / "load-tests" / "results" / f"{args.label}.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(
        json.dumps(
            {"environment": env, "args": vars(args), "results": [asdict(r) for r in results]},
            indent=2,
        )
    )

    print(
        "\n| target/s | produced/s | processed/s (steady) | p50 ms | p95 ms | p99 ms "
        "| peak lag | drain s | CPU avg % | RSS MiB |"
    )
    print("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in results:
        print(
            f"| {r.target_rate:,} | {r.produced_rate:,.0f} | {r.processed_rate_steady:,.0f} | "
            f"{r.latency_p50_ms} | {r.latency_p95_ms} | {r.latency_p99_ms} | {r.peak_lag:,} | "
            f"{r.drain_s if r.drain_s is not None else 'n/a'} | {r.cpu_pct_avg} | {r.rss_mib_max} |"
        )
    print(f"\nWrote {out}")
    return 0


if __name__ == "__main__":
    mp.set_start_method("spawn", force=True)
    sys.exit(main())
