# Performance

All numbers in this document were measured on the machine described below with
`load-tests/run_load_test.py`. Nothing here is extrapolated. Raw results
(including per-level environment metadata) are committed in
`load-tests/results/*.json`.

---

## 1. Test environment

| Item | Value |
|---|---|
| Machine | Apple M3 Pro, 11 CPU cores, 18 GiB RAM |
| OS | macOS 27.2.1 (Darwin 27.2.0, arm64) |
| Python | 3.12.13 |
| Kafka | 4.4.0, single broker, KRaft, native (Homebrew), 6 partitions, RF=1 |
| Redis | 8.12.2, single instance, native (Homebrew), persistence disabled |
| Docker | not used (Docker was not available on the benchmark machine) |
| Date | 2026-12-19 |

Producers, processors, Kafka and Redis all share the same laptop, so every
process competes for the same CPU cores. Absolute numbers will differ on other
hardware; the relative comparison between configurations is the useful part.

---

## 2. What is measured

The harness exercises the hot path **Kafka → Stream Processor → Redis**:

1. Starts *N* real `python -m services.stream_processor` processes in a fresh
   consumer group, each exposing Prometheus metrics on its own port.
2. Drives the dedicated `load.ticks` topic (6 partitions, key = symbol) from
   *M* producer processes at a fixed target rate for `warmup + duration`
   seconds. 16 synthetic symbols `LD00..LD15`; a price jump every 997 events per
   producer stream triggers volatility signals so the signal path is exercised
   too. Signals/DLQ go to `load.signals` / `load.dlq` so the live API is not
   affected.
3. Each event's `ingest_time` is stamped at send time, so
   `pipeline_ingest_to_processed_seconds` measures **producer send → Kafka →
   consumer poll → validate → state/statistics/signal → Redis materialization
   queued** (for batched writes the Redis flush happens right after the poll
   batch; its latency is reported separately).
4. Scrapes Prometheus once per second; throughput, latency percentiles and Redis
   latency are computed from **histogram deltas over the steady-state window
   only** (warm-up excluded), using the same linear interpolation as
   Prometheus' `histogram_quantile`. Percentiles are therefore bucket-
   interpolated, not exact order statistics (bucket edges: `shared/observability.py`).
5. Records peak consumer lag, CPU / RSS of the processor processes (`ps`),
   and how long the backlog takes to drain after producers stop.

The Feed Gateway and the WebSocket hop are **not** part of this benchmark; the
gateway's publish path is lightweight by design (ADR-005) and the simulator
cannot generate 100k ev/s over a single WebSocket on this machine. The live
end-to-end demo (simulator → gateway → processor → API) was verified
separately at 40 ev/s (see `docs/implementation-status.md`).

Reproduce:

```bash
python load-tests/run_load_test.py --rates 1000,10000,50000,100000 \
    --duration 30 --warmup 5 --processors 1 --batch-writes false --label baseline
python load-tests/run_load_test.py --rates 1000,10000,50000,100000 \
    --duration 30 --warmup 5 --processors 1 --batch-writes true --label batched
python load-tests/run_load_test.py --rates 50000,100000 \
    --duration 30 --warmup 5 --processors 3 --batch-writes true --label batched-3proc
```

---

## 3. Baseline — per-event Redis writes (Stage 16)

One processor, `PROCESSOR_REDIS_BATCH_WRITES=false` (every accepted event does
its own `HSET market:*`, `HSET metrics:*` and, for signals, a pipeline).
30 s steady state after 5 s warm-up.

| target ev/s | produced ev/s | processed ev/s (steady) | p50 ms | p95 ms | p99 ms | peak lag | drain s | CPU avg % | RSS MiB |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 988 | 990 | 5.43 | 8.09 | 9.78 | 4 | 0.0 | 27.8 | 56.0 |
| 10,000 | 9,921 | 5,621 | 7,882 | 17,315 | 19,463 | 130,453 | 26.7 | 74.5 | 86.4 |
| 50,000 | 49,596 | 5,727 | 17,611 | 29,678 | 52,206 | 1,415,752 | not drained in 90 s | 74.9 | 83.1 |
| 100,000 | 99,121 | 5,427 | 18,617 | 44,981 | 56,996 | 3,128,499 | not drained in 90 s | 74.5 | 89.5 |

Redis write latency per event: p50 0.15–0.31 ms, p99 0.20–0.50 ms. Processing
time per record (decode → statistics → signal, excluding Redis): p99 ≤ 0.1 ms.
Errors: 0 Redis errors, 0 DLQ events.

**Interpretation.** At 1k ev/s the pipeline keeps up with ~5 ms p50 / ~10 ms
p99 end-to-end latency, most of which is the producer's 5 ms `linger_ms`
batching plus consumer poll latency. Above ~5.6k ev/s a single processor
saturates: latency becomes queueing delay (seconds) and lag grows without
bound.

### Bottleneck analysis

- Per-record CPU work (decode, state, statistics, signal) is ≤ 0.1 ms p99 —
  enough for >10k ev/s on one core.
- Each event pays ≥ 2 sequential Redis round trips at ~0.15 ms each
  (~0.3 ms/event ⇒ ~3.3k–6k ev/s ceiling), which matches the observed
  ~5.6k ev/s plateau.
- CPU sat at ~75% rather than 100%: the event loop was **waiting on Redis
  round trips**, not computing.

The bottleneck is therefore Redis round-trip latency per event, not Kafka,
statistics, or CPU.

---

## 4. Optimization — batched Redis writes (Stage 17, ADR-021)

One change: `PROCESSOR_REDIS_BATCH_WRITES=true`. Within one Kafka poll batch
(up to `max_poll_records=500`) the processor keeps only the **latest** market
and metrics state per symbol and appends signals, then writes everything with
**one Redis pipeline** (`RedisStateRepository.write_batch`) before offsets are
committed. Correctness is unchanged: Redis is a "latest value" view, so
intermediate per-symbol states inside one batch are not needed (ADR-021).

| target ev/s | produced ev/s | processed ev/s (steady) | p50 ms | p95 ms | p99 ms | peak lag | drain s | CPU avg % | RSS MiB |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 984 | 986 | 5.42 | 8.00 | 9.62 | 0 | 0.0 | 27.3 | 55.8 |
| 10,000 | 9,878 | 9,904 | 5.03 | 9.54 | 9.96 | 0 | 0.0 | 37.0 | 78.8 |
| 50,000 | 49,283 | 40,578 | 1,378 | 10,813 | 14,163 | 316,720 | 21.0 | 96.6 | 106.6 |
| 100,000 | 98,504 | 39,534 | 11,253 | 24,489 | 28,898 | 2,082,562 | 52.0 | 95.9 | 98.4 |

Redis pipeline latency per flush: p50 0.27–0.69 ms, p99 0.76–1.36 ms.
Errors: 0.

**Result.** Single-processor sustainable throughput rose from **~5.6k ev/s to
~40k ev/s (≈7×)**. 10k ev/s is now handled with p99 < 10 ms and zero lag.
At 1k ev/s latency is unchanged (5.4 ms p50 / 9.6 ms p99). The processor is now
**CPU-bound** (~96% of one core), so the next lever is parallelism.

The default was changed to `redis_batch_writes=True` based on this result.

---

## 5. Horizontal scaling — 3 processors, batched writes

Same consumer group, 3 processor processes sharing the 6 partitions.

| target ev/s | produced ev/s | processed ev/s (steady) | p50 ms | p95 ms | p99 ms | peak lag | drain s | CPU avg % (sum) | RSS MiB (sum) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50,000 | 49,317 | 49,407 | 5.81 | 10.29 | 14.09 | 62 | 0.01 | 136.5 | 180.8 |
| 100,000 | 97,864 | 93,802 | 12.60 | 5,677 | 7,135 | 172,812 | 4.1 | 245.9 | 201.2 |

**Result.** Three processors sustain **50k ev/s with p99 ≈ 14 ms and no
backlog**. At 100k ev/s they process ~94k ev/s steady; the median stays at
12.6 ms but the tail grows to seconds and a ~170k backlog drains 4 s after
producers stop. On this laptop the 4 producer processes, the broker and Redis
share the same 11 cores, so 100k ev/s is at the edge of what the single
machine can host; it is not a statement about processor scalability alone.

Scaling is limited to **6 processors** by the partition count (partition by
symbol, ADR-003).

---

## 6. Failure-scenario measurements

From `tests/integration/test_failure_modes.py` (run 2026-12-19):

| Scenario | Measurement |
|---|---|
| Processor SIGKILL with uncommitted work, restart in same group | caught up 7.1–13.2 s after restart (dominated by Kafka session timeout of the dead member); no event lost (rolling window shows 58 observations = all 60 events re-processed) |
| 50,000-event burst into `market.ticks` (one processor, batched writes) | produced in 1.69–1.99 s, drained 0–0.01 s after last send, peak backlog 392–431, ~25–30k ev/s observed (producer-bound) |
| Redis killed mid-stream | consumption and offset commits continued; `processor_redis_errors_total` incremented; view refreshed by the next event after Redis restarted |

---

## 7. Live pipeline

With the full stack (simulator 40 ev/s with anomalies → gateway → Kafka →
processor → Redis → API → dashboard), Prometheus reported
`pipeline_ingest_to_processed_seconds` p99 ≈ 2.6 ms (mean ≈ 3 ms) — at this
rate the processor polls immediately and there is no producer linger.

---

## 8. Known limitations of these measurements

- Single machine; producers, broker, Redis and processors compete for CPU.
- Single Kafka broker, RF=1, Redis without persistence — durability settings of
  a production deployment (RF=3, `acks=all`, AOF) will add latency.
- Load producers use `acks=1` and `linger_ms=5`; the gateway's default is
  `acks=1` as well.
- Percentiles are interpolated from Prometheus histogram buckets.
- The WebSocket ingest hop and API fan-out are not included in the load test.
- The baseline/batched/3-processor runs used `market.ticks`; the harness was
  afterwards switched to the dedicated `load.ticks` topic. A 10k ev/s check on
  `load.ticks` reproduced the batched result (9,965 ev/s, p99 9.9 ms).
