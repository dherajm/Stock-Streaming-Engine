# Load Tests

`run_load_test.py` benchmarks the hot path **Kafka → Stream Processor → Redis**
at fixed target rates and reports throughput, p50/p95/p99 end-to-end latency,
Redis latency, consumer lag, drain time, CPU and memory.

```bash
# Kafka + Redis must be running (Docker or native)
python load-tests/run_load_test.py --rates 1000,10000,50000,100000 \
    --duration 30 --warmup 5 --processors 1 --batch-writes true --label batched
# or
make load-test RATES=1000,10000 DURATION=30 PROCESSORS=1 LABEL=mine
```

| Option | Meaning |
|---|---|
| `--rates` | comma-separated target events/s, one level each |
| `--duration` / `--warmup` | steady-state seconds measured / seconds discarded |
| `--processors` | processor processes in one consumer group (max 6 = partitions) |
| `--producers` | producer processes (default: 1 per 25k ev/s) |
| `--batch-writes` | `PROCESSOR_REDIS_BATCH_WRITES` for the processors |
| `--label` / `--out` | result name / explicit output path |

The harness uses its own topics (`load.ticks`, `load.signals`, `load.dlq`,
created on demand) and synthetic symbols `LD00..LD15`, so it does not disturb
a running demo. Results are written to `load-tests/results/<label>.json` with
environment metadata.

Committed results (Apple M3 Pro, native Kafka 4.4 / Redis 8.12):

| File | Configuration |
|---|---|
| `results/baseline.json` | 1 processor, per-event Redis writes |
| `results/batched.json` | 1 processor, batched Redis writes (ADR-021) |
| `results/batched-3proc.json` | 3 processors, batched Redis writes |

Analysis: [docs/performance.md](../docs/performance.md).
