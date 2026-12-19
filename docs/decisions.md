# Architecture Decision Records

## Fault-Tolerant Real-Time Market Data Streaming Platform

This document records important architectural decisions.

The purpose is to prevent the implementation agent from repeatedly reconsidering settled decisions unless new evidence requires a change.

---

## ADR-001 — Kafka as the Durable Event Backbone

**Status:** Accepted

### Decision

Kafka is the durable event backbone for market events and derived signals.

### Rationale

Kafka provides:

- durable event storage
- consumer-group based processing
- replay capability
- horizontal partitioning
- producer/consumer decoupling
- buffering during downstream slowdowns

Kafka is the canonical event stream.

Redis is not a replacement for Kafka.

---

## ADR-002 — Redis as a Materialized View

**Status:** Accepted

### Decision

Redis stores current and derived market state for low-latency access.

### Rationale

The frontend needs fast access to:

- latest price
- latest quantity
- recent metrics
- latest signal

These values do not need to be the authoritative historical record.

Kafka remains the source of truth.

---

## ADR-003 — Partition Kafka by Symbol

**Status:** Accepted

### Decision

Kafka records use:

```text
key = symbol
```

### Rationale

This preserves ordering for events belonging to the same symbol while allowing different symbols to be processed in parallel.

---

## ADR-004 — At-Least-Once Processing

**Status:** Accepted

### Decision

The initial system uses at-least-once processing.

### Rationale

Exactly-once processing introduces additional complexity that is not required for the initial system.

Therefore processing components must tolerate duplicate events.

---

## ADR-005 — Lightweight Feed Gateway

**Status:** Accepted

### Decision

The Feed Gateway performs ingestion responsibilities only.

It should:

- maintain WebSocket connections
- reconnect
- parse data
- validate data
- normalize data
- publish to Kafka

It should not perform expensive statistical calculations.

### Rationale

Keeping ingestion lightweight allows it to absorb high-throughput network traffic without becoming coupled to analytics processing.

---

## ADR-006 — Stateful Statistical Processing

**Status:** Accepted

### Decision

Rolling statistical calculations occur in the Stream Processor.

The initial model uses:

```text
log returns
rolling mean
rolling standard deviation
z-score
```

### Rationale

The model is:

- computationally inexpensive
- explainable
- deterministic
- easy to test
- appropriate for an initial real-time anomaly detector

---

## ADR-007 — Volatility Spike Threshold

**Status:** Accepted

### Decision

The initial volatility signal is:

```text
abs(z_score) >= 3.0
```

The threshold must be configurable.

### Rationale

A three-standard-deviation threshold provides a simple initial anomaly rule while leaving room for later calibration.

This is an engineering baseline, not a claim about financial significance.

---

## ADR-008 — Event-Time Handling

**Status:** Accepted

### Decision

Version 1 processes events primarily in Kafka arrival/partition order.

The original provider event timestamp is retained.

The system detects and records out-of-order events but does not initially implement sophisticated event-time windows or watermarks.

### Rationale

True event-time processing adds substantial complexity.

It can be introduced after the basic pipeline is reliable.

---

## ADR-009 — DLQ for Permanent Failures

**Status:** Accepted

### Decision

Events that cannot be successfully processed after configured retries are written to:

```text
market.dlq
```

### Rationale

A malformed event must not stop processing of healthy market events.

The DLQ also enables later inspection and replay.

---

## ADR-010 — Replay Through Kafka

**Status:** Accepted

### Decision

Replayed DLQ events must re-enter the normal pipeline through:

```text
market.ticks
```

They must not be written directly into Redis or other downstream state.

### Rationale

Replay should exercise the same validation and processing path as normal events.

---

## ADR-011 — Docker Compose Initially

**Status:** Accepted

### Decision

Local deployment uses Docker Compose.

Kubernetes is intentionally out of scope for the initial implementation.

### Rationale

The project's initial objective is to demonstrate:

- streaming architecture
- reliability
- latency
- fault tolerance
- scalability

Kubernetes would add operational complexity without being necessary to prove these concepts.

---

## ADR-012 — Python Backend

**Status:** Accepted

### Decision

Python is the default backend implementation language.

Preferred technologies include:

- Python 3.12+
- asyncio
- FastAPI
- Pydantic
- Redis async client
- Kafka client
- NumPy
- pytest

### Rationale

Python provides a productive environment for asynchronous networking, APIs, statistical processing, and rapid experimentation.

Performance must be measured rather than assumed.

---

## ADR-013 — React/TypeScript Frontend

**Status:** Accepted

### Decision

The frontend uses React and TypeScript.

### Rationale

The dashboard requires:

- WebSocket integration
- real-time updates
- interactive charts
- structured state management

React/TypeScript provides a straightforward implementation path.

---

## ADR-014 — Performance Claims Must Be Measured

**Status:** Accepted

### Decision

No throughput, latency, scalability, or reliability claim should be presented as fact without measurement.

Benchmark results must include the test environment and methodology.

### Rationale

Performance depends on:

- CPU
- memory
- Docker configuration
- Kafka partitions
- producer/consumer configuration
- Redis configuration
- event size
- processing logic
- workload characteristics

Therefore theoretical capacity is insufficient.

---

## ADR-015 — Avoid Premature Complexity

**Status:** Accepted

### Decision

Do not introduce infrastructure or abstractions unless they solve a demonstrated requirement.

Examples of initially unnecessary complexity:

- Kubernetes
- service mesh
- distributed databases
- complex ML pipelines
- unnecessary microservices
- exactly-once semantics
- sophisticated event-time frameworks

### Rationale

The initial goal is a robust, measurable reference implementation.

Complexity can be introduced later when justified by evidence.

---

## ADR-016 — Stream Processor Bounded Duplicate Retention & Offset Commits

**Status:** Accepted

### Decision

1. **Duplicate Detection:** The Stream Processor tracks recently processed `event_id` values per symbol using a bounded FIFO/LRU set (default: 10,000 IDs per symbol). When an event ID is re-observed, it is categorized as a duplicate and ignored without advancing symbol price or sequence state.
2. **Offset Commit Semantics:** The processor disables Kafka auto-commit (`enable_auto_commit=False`) and manually commits offsets asynchronously after processing batches of events and upon graceful shutdown. This guarantees at-least-once delivery semantics without message loss on sudden crashes.
3. **Out-of-Order Handling:** Sequence regression (`provider_sequence < last_provider_sequence`) is detected, recorded in telemetry, and rejected from advancing latest state.

### Rationale

- In-memory event ID sets must be strictly bounded to prevent memory exhaustion under continuous streaming.
- Manual offset commits after processing ensure that uncommitted records will be safely re-delivered if a processor pod or process restarts.
- Because duplicate detection is stateful and idempotent, re-processing previously delivered events after a crash will not corrupt market state.

---

## ADR-017 — Redis Materialized State Schema, Hash Representation, and Fault Boundary

**Status:** Accepted

### Decision

1. **Redis Key Pattern:** Materialized market state is indexed by instrument symbol under the key pattern:
   ```text
   market:{symbol}
   ```
   (e.g., `market:AAPL`).

2. **Data Structure & Representation:**
   Materialized state is persisted as a **Redis Hash** (`HSET`) storing string-encoded scalar values:
   - `symbol`: Instrument symbol (e.g. `"AAPL"`).
   - `price`: Exact decimal execution price as string (e.g. `"228.42"`).
   - `quantity`: Exact decimal trade volume as string (e.g. `"100"`).
   - `change_pct`: Price change percentage relative to the previous accepted price, formatted to 4 decimal places (e.g. `"0.5231"`), or empty string `""` for the first event of a symbol.
   - `event_time`: UTC ISO-8601 timestamp with trailing `"Z"` from the canonical event.
   - `updated_at`: UTC ISO-8601 timestamp of when Redis materialization occurred.

3. **Change Percentage Formula:**
   ```text
   change_pct = ((current_price - previous_price) / previous_price) * 100
   ```
   For the first observed event of a symbol where `previous_price` is unavailable, `change_pct` evaluates to `None` and is serialized as empty in Redis.

4. **Fault Tolerance Boundary:**
   Redis serves exclusively as a low-latency materialized query view, not the authoritative event store. If Redis is temporarily unreachable or experiences write errors:
   - The failure is logged and recorded in telemetry (`redis_errors`).
   - The processor does **NOT** terminate or crash.
   - Kafka event consumption and offset commits continue without interruption.
   - Subsequent events automatically refresh Redis once connectivity is restored.

### Rationale

- Redis Hashes provide $O(1)$ single-field and multi-field retrieval, avoiding full JSON payload deserialization for targeted price checks.
- Human-readable Redis Hashes simplify real-time debugging with standard `redis-cli` tools.
- Decoupling Redis availability from the Kafka consumer loop preserves streaming pipeline liveness during database maintenance or network blips.
---

## ADR-018 — Rolling Volatility Model: Trailing Window, Warm-up, Zero Variance

**Status:** Accepted

### Decision

1. For each accepted (non-duplicate, in-order) event the processor computes the
   log return `r_t = ln(P_t / P_{t-1})`.
2. `mean` and sample standard deviation (`ddof=1`) are computed over the
   **trailing** window of the previous `PROCESSOR_STAT_WINDOW_SIZE` returns
   (default 100), **excluding** `r_t`. `z = (r_t − mean) / std`.
   Including the current return would shrink its own z-score and mask spikes.
3. No z-score (and therefore no signal) is produced until
   `PROCESSOR_STAT_MIN_OBSERVATIONS` (default 30) trailing returns exist, or
   when `std == 0` (constant prices). These are reported as `z_score = null`,
   never as 0 or infinity.
4. A `VOLATILITY_SPIKE` signal is emitted when `|z| ≥ PROCESSOR_VOLATILITY_THRESHOLD`
   (default 3.0), `model_version = "volatility-v1"`.
5. A window update is atomic: statistics are computed first and the window is
   mutated only after success, so a retried event (ADR-020) cannot be counted
   twice.

### Rationale

Simple, explainable and testable (AGENTS.md §17); hand-computed fixtures in
`tests/unit/test_statistics.py` verify the formulas.

---

## ADR-019 — Redis Key Layout for Metrics and Signals; API Reads Redis, Signals From Kafka

**Status:** Accepted

### Decision

In addition to `market:{symbol}` (ADR-017):

| Key | Type | Contents |
|---|---|---|
| `metrics:{symbol}` | Hash | `log_return`, `rolling_mean`, `volatility`, `z_score`, `rolling_volume`, `observations`, `window_size`, `updated_at` (empty string = null) |
| `signal:{symbol}` | String | latest `SignalEvent` JSON |
| `signals:recent` | List | most recent signals, newest first, capped (LPUSH + LTRIM) |

The API serves REST endpoints from Redis only. Its WebSocket pushes market
updates by polling Redis (`API_POLL_INTERVAL_SECONDS`, default 0.25 s, sending
only when `updated_at` changes) and pushes signals from its own Kafka consumer
on `market.signals` with a unique group per API instance
(`market-api-<uuid>`, so every instance sees every signal).

### Rationale

- Keeps Redis a view and Kafka the event transport (ADR-001/002); Redis
  pub/sub would be a second, non-durable event bus.
- Polling bounds per-client work and naturally coalesces bursts.
- Per-instance consumer groups make API instances horizontally scalable
  without coordination.

---

## ADR-020 — DLQ Retry Policy, Gateway DLQ Origin, and Patched Replay

**Status:** Accepted

### Decision

1. **Permanent failures** (malformed JSON, schema validation) are sent to
   `market.dlq` immediately with `retry_count = 1`.
2. **Unexpected processing exceptions** for a valid event are retried
   in-process up to `PROCESSOR_MAX_PROCESSING_ATTEMPTS` (default 3) with
   `PROCESSOR_RETRY_BACKOFF_SECONDS` backoff, then sent to the DLQ as
   `PROCESSING_ERROR` with the attempt count.
3. If the processor cannot publish a DLQ record, the error **surfaces** and the
   offset is not committed — a record is never silently dropped.
4. The Feed Gateway also routes invalid WebSocket messages to `market.dlq`
   with `original_topic = "feed.websocket"`, `original_partition = 0` and
   `original_offset` = the gateway's received-message counter (there is no
   Kafka offset yet). Gateway DLQ publish failures are logged and counted but
   do not block ingestion (ADR-005).
5. The replayer (`python -m services.dlq_replayer`) reads the DLQ without a
   consumer group, can apply a JSON `--patch` to fix a payload, stamps
   `ingest_time` if missing, re-validates as `MarketEvent` and refuses to send
   still-invalid payloads. Replays go to `market.ticks` with `key = symbol`
   (ADR-010).

---

## ADR-021 — Batched Redis Writes per Kafka Poll Batch

**Status:** Accepted (default enabled)

### Context

Stage 16 load testing showed a single processor saturating at ~5.6k ev/s with
per-event Redis writes, with ~75% CPU and ≤ 0.1 ms p99 CPU work per record:
the bottleneck was ≥ 2 sequential Redis round trips per event
(`docs/performance.md`).

### Decision

With `PROCESSOR_REDIS_BATCH_WRITES=true` (now the default) the processor keeps
only the latest market and metrics state per symbol within one Kafka poll
batch, appends signals, and writes everything in **one Redis pipeline**
(`RedisStateRepository.write_batch`) after the batch and **before** offsets are
committed.

### Consequences

- Single-processor throughput ~5.6k → ~40k ev/s (≈7×); latency at 1k–10k ev/s
  unchanged (p99 ≈ 10 ms). Measured, see `docs/performance.md`.
- Intermediate per-symbol states inside one poll batch are not written. This is
  acceptable because Redis is a latest-value view; every signal is still
  written.
- One Redis error now affects a whole batch and is counted once per failed
  flush, not once per event.
- `false` remains available for debugging and comparison.
