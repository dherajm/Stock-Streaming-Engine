# Implementation Plan

## Fault-Tolerant Real-Time Market Data Streaming Platform

**Version:** 1.0  
**Status:** Active Plan

---

# 1. Purpose

This document defines the staged implementation plan for the platform.

The project must be implemented incrementally.

Each stage should:

1. Have a clearly defined scope.
2. Build on previously completed stages.
3. Have automated tests.
4. Have an observable success condition.
5. Update the implementation status.
6. Avoid unnecessary changes to unrelated components.

The agent should not implement future stages prematurely.

---

# 2. Development Philosophy

The implementation should progress from:

```text id="n1v6dq"
Infrastructure
      ↓
Data generation
      ↓
Data ingestion
      ↓
Durable streaming
      ↓
Stateful processing
      ↓
Analytics
      ↓
API
      ↓
Frontend
      ↓
Reliability
      ↓
Observability
      ↓
Performance
```

At every stage, the system should remain understandable and testable.

---

# 3. Stage Overview

| Stage | Component | Primary Result |
|---:|---|---|
| 0 | Project bootstrap | Repository + development environment |
| 1 | Infrastructure | Kafka + Redis + monitoring |
| 2 | Event contracts | Shared schemas |
| 3 | Market simulator | Realistic WebSocket feed |
| 4 | Feed gateway | WebSocket → Kafka |
| 5 | Stream processor | Kafka → processing pipeline |
| 6 | Redis | Materialized market state |
| 7 | Analytics | Volatility detection |
| 8 | Signals | Kafka signal stream |
| 9 | DLQ | Failure isolation |
| 10 | DLQ replay | Failed-event recovery |
| 11 | API | REST access |
| 12 | API WebSocket | Live client streaming |
| 13 | Frontend | Live dashboard |
| 14 | Observability | Metrics + dashboards |
| 15 | Reliability testing | Failure scenarios |
| 16 | Load testing | Throughput benchmarks |
| 17 | Optimization | Measurement-driven improvements |
| 18 | Documentation | Final engineering documentation |

---

# 4. Stage 0 — Project Bootstrap

## Objective

Create the repository structure and development tooling without implementing business logic.

## Tasks

Create:

```text id="w2znrm"
services/
shared/
infrastructure/
frontend/
simulator/
load-tests/
docs/
```

Create:

```text id="kq7wvl"
README.md
.env.example
.gitignore
Makefile
```

Configure:

- Python environment
- linting
- formatting
- testing
- type checking where practical

## Tests

Verify:

```text id="e8d2gk"
test runner works
linting works
application packages import
```

## Definition of Done

- repository structure exists
- tests execute
- development commands are documented
- no unnecessary application logic has been added

---

# 5. Stage 1 — Infrastructure

## Objective

Create the local infrastructure.

## Components

```text id="7gq8jv"
Kafka
Redis
Prometheus
Grafana
```

Use Docker Compose.

## Tasks

Implement:

- Docker Compose
- health checks
- persistent volumes where appropriate
- Kafka configuration
- Redis configuration
- Prometheus configuration
- Grafana configuration

Create the required Kafka topics:

```text id="qqf17n"
market.ticks
market.signals
market.dlq
```

Make partition count configurable.

## Verification

Run:

```bash id="bhrv1e"
docker compose up
```

Verify:

- Kafka starts
- Redis starts
- Prometheus starts
- Grafana starts
- topics exist
- services can reach Kafka
- services can reach Redis

## Definition of Done

Infrastructure can start from a clean environment.

---

# 6. Stage 2 — Event Contracts

## Objective

Implement canonical schemas.

## Tasks

Create shared models for:

```text id="i2g0nz"
MarketEvent
SignalEvent
DLQEvent
```

Use Pydantic.

Implement:

- field validation
- serialization
- deserialization
- schema version
- timestamp handling
- event IDs

## Tests

Test:

- valid events
- missing fields
- invalid prices
- invalid quantities
- invalid timestamps
- invalid schema versions
- serialization/deserialization

## Definition of Done

All services can import and use the same canonical event models.

---

# 7. Stage 3 — Market Simulator

## Objective

Create a realistic external market-data simulator.

## Architecture

```text id="qk4lzr"
Market Simulator
       │
       │ WebSocket
       ▼
Future Feed Gateway
```

## Tasks

Implement:

- WebSocket server
- configurable symbols
- configurable event rate
- price simulation
- quantity simulation
- sequence numbers
- event IDs
- timestamps

Support test scenarios:

```text id="7hwk1d"
normal
volatility spike
volume spike
duplicate
out-of-order
malformed
burst
```

Configuration:

```text id="4fj0ha"
SYMBOLS
EVENTS_PER_SECOND
ANOMALY_RATE
DUPLICATE_RATE
OUT_OF_ORDER_RATE
INVALID_EVENT_RATE
BURST_SIZE
```

## Tests

Test:

- WebSocket connection
- event generation
- configurable rate
- sequence numbers
- anomaly generation
- malformed payload generation

## Definition of Done

The simulator behaves like an external streaming market-data source.

---

# 8. Stage 4 — Feed Gateway

## Objective

Bridge the WebSocket feed to Kafka.

## Architecture

```text id="evj6ql"
Simulator
    │
    │ WebSocket
    ▼
Feed Gateway
    │
    │ MarketEvent
    ▼
Kafka: market.ticks
```

## Tasks

Implement:

- WebSocket client
- connection management
- heartbeat
- reconnect
- exponential backoff
- resubscription
- payload parsing
- validation
- normalization
- ingestion timestamp
- Kafka producer

Kafka key:

```text id="n6c4un"
symbol
```

## Tests

Test:

- successful connection
- reconnect
- malformed input
- normalization
- Kafka publishing
- correct Kafka key

## Definition of Done

Simulator events arrive in Kafka through the Feed Gateway.

---

# 9. Stage 5 — Stream Processor

## Objective

Build the stateful Kafka consumer.

## Architecture

```text id="v7b55b"
Kafka: market.ticks
        │
        ▼
Stream Processor
        │
        ▼
Per-symbol state
```

## Tasks

Implement:

- Kafka consumer
- consumer group
- per-symbol state
- event processing loop
- duplicate detection
- sequence tracking
- out-of-order detection

Initial state:

```text id="tw3t5f"
last_price
previous_price
recent_returns
last_event_time
last_provider_sequence
```

Do not implement advanced statistics yet.

## Tests

Test:

- consumption
- consumer group behavior
- state creation
- state updates
- duplicate handling
- out-of-order detection

## Definition of Done

The processor reliably consumes market events and maintains per-symbol state.

---

# 10. Stage 6 — Redis Materialized State

## Objective

Expose current market state through Redis.

## Architecture

```text id="gr5y4u"
Kafka
  ↓
Processor
  ↓
Redis
```

## Tasks

Create:

```text id="e3ik4a"
market:{symbol}
```

Store:

```text id="9twqwb"
symbol
price
quantity
event_time
change_pct
updated_at
```

Implement Redis access abstraction.

Do not scatter Redis commands throughout processing logic.

## Tests

Test:

- write
- read
- update
- serialization
- Redis failure handling

## Definition of Done

Latest market state is available from Redis.

---

# 11. Stage 7 — Statistical Engine

## Objective

Implement rolling statistical calculations.

## Tasks

Implement:

```text id="z8vlpj"
log return
rolling mean
rolling standard deviation
z-score
```

Use configurable window size.

Default:

```text id="p4z0kh"
100 observations
```

Default threshold:

```text id="z7f0d4"
3.0
```

Do not generate signals until sufficient observations exist.

## Tests

Test calculations independently of Kafka and Redis.

Use known input sequences and expected results.

Test:

- normal returns
- constant prices
- sudden price movement
- insufficient observations
- zero standard deviation

## Definition of Done

Statistical calculations are independently tested and integrated into processor state.

---

# 12. Stage 8 — Signal Generation

## Objective

Generate and publish volatility signals.

## Architecture

```text id="sp5v0c"
MarketEvent
    ↓
Statistics
    ↓
Z-score
    ↓
Threshold
    ↓
SignalEvent
    ↓
Kafka: market.signals
```

## Tasks

Generate:

```text id="m83ywu"
VOLATILITY_SPIKE
```

Publish using:

```text id="7j7suj"
Kafka key = symbol
```

Update Redis:

```text id="f4b4jo"
signal:{symbol}
```

## Tests

Test:

- signal generation
- threshold behavior
- signal schema
- Kafka publishing
- Redis latest-signal state

## Definition of Done

A simulated volatility event produces a valid signal visible through Kafka and Redis.

---

# 13. Stage 9 — Dead Letter Queue

## Objective

Isolate permanent failures.

## Tasks

Implement:

- retry policy
- error classification
- DLQ event construction
- DLQ publishing

Permanent failures should include:

```text id="j32c0k"
schema validation
invalid price
invalid quantity
invalid timestamp
unsupported event
```

## Tests

Inject malformed events.

Verify:

```text id="e8e0nt"
bad event → retry → DLQ
```

and:

```text id="z5l1uw"
good events continue
```

## Definition of Done

Poisoned events cannot stop healthy market processing.

---

# 14. Stage 10 — DLQ Replay

## Objective

Allow failed events to be recovered.

## Tasks

Create a CLI.

Commands:

```bash id="aq3jpe"
python -m dlq_replayer list
```

```bash id="m9wq5c"
python -m dlq_replayer inspect --event-id <ID>
```

```bash id="q4zbr4"
python -m dlq_replayer replay --event-id <ID>
```

Replay through:

```text id="e1r2j4"
Kafka
  ↓
market.ticks
  ↓
normal processing
```

Never directly modify Redis during replay.

## Tests

Test:

- listing
- inspection
- replay
- invalid event handling
- successful reprocessing

## Definition of Done

A DLQ event can be inspected and reintroduced into the normal pipeline.

---

# 15. Stage 11 — REST API

## Objective

Expose current market state.

## Endpoints

```text id="jj5g8b"
GET /health
GET /ready
GET /api/v1/market
GET /api/v1/market/{symbol}
GET /api/v1/market/{symbol}/metrics
GET /api/v1/market/{symbol}/signal
```

## Architecture

```text id="m9dfx1"
Client
  ↓
FastAPI
  ↓
Redis
```

## Tests

Test:

- successful responses
- invalid symbols
- missing symbols
- dependency failures
- response schemas

## Definition of Done

A client can retrieve current market state and metrics through HTTP.

---

# 16. Stage 12 — API WebSocket

## Objective

Provide real-time client updates.

## Endpoint

```text id="8f4jz3"
/ws/market
```

## Tasks

Implement:

- client connection
- subscription
- unsubscription
- market updates
- signal updates
- structured errors
- disconnect handling

Example:

```json id="h72u4q"
{
  "action": "subscribe",
  "symbols": ["AAPL", "NVDA"]
}
```

## Tests

Test:

- connection
- subscription
- unsubscription
- multiple symbols
- multiple clients
- malformed client messages
- disconnect

## Definition of Done

A client can subscribe and receive live market updates.

---

# 17. Stage 13 — Frontend

## Objective

Create the live dashboard.

## Components

Build:

```text id="4qg6as"
MarketTable
InstrumentPanel
PriceChart
VolatilityChart
SignalFeed
SystemStatus
ConnectionIndicator
```

## Requirements

The dashboard should show:

- live prices
- price changes
- volume
- volatility
- z-score
- signal status
- price chart
- volatility chart
- recent alerts
- connection status

## Definition of Done

A user can open the dashboard and observe live market activity and volatility alerts.

---

# 18. Stage 14 — Observability

## Objective

Make system behavior measurable.

## Tasks

Add Prometheus metrics to every relevant service.

Measure:

```text id="z7wqfy"
events received
events produced
events consumed
invalid events
duplicates
out-of-order events
signals
DLQ events
reconnects
processing latency
Redis latency
consumer lag
```

Implement Grafana dashboards.

---

# 19. Stage 15 — Failure Testing

## Objective

Prove the system behaves correctly during failures.

Test:

### WebSocket failure

```text id="qgk0e7"
kill simulator
↓
gateway detects disconnect
↓
reconnect
↓
resume
```

### Processor failure

```text id="t0s89u"
kill processor
↓
Kafka retains events
↓
restart processor
↓
processing resumes
```

### Redis failure

```text id="g5d2kh"
stop Redis
↓
errors become observable
↓
restore Redis
↓
processing behavior verified
```

### Poison event

```text id="w8owzq"
invalid event
↓
DLQ
↓
healthy events continue
```

### Traffic burst

```text id="y9x8aw"
normal rate
↓
large burst
↓
Kafka buffers
↓
consumer lag increases
↓
processor catches up
```

Document results in:

```text id="s7f7g4"
docs/failure-modes.md
```

---

# 20. Stage 16 — Load Testing

## Objective

Measure actual system capacity.

Test progressively:

```text id="g9f2br"
1k events/sec
10k events/sec
50k events/sec
100k events/sec
```

The test must not assume the system can handle every rate.

Measure:

```text id="4mj5qo"
throughput
p50 latency
p95 latency
p99 latency
consumer lag
CPU
memory
Redis latency
error rate
DLQ rate
```

Run tests for long enough to distinguish startup behavior from steady state.

Document environment details:

```text id="w5v0u6"
CPU
RAM
OS
Docker version
Kafka configuration
Redis configuration
processor count
partition count
```

---

# 21. Stage 17 — Performance Optimization

## Objective

Optimize only after obtaining measurements.

Potential bottlenecks:

```text id="e5of1f"
JSON serialization
Kafka producer configuration
Kafka consumer configuration
Python event loop
Redis round trips
statistical calculations
logging
frontend rendering
```

Optimization process:

```text id="1mx6l7"
Measure
  ↓
Identify bottleneck
  ↓
Change one thing
  ↓
Benchmark
  ↓
Compare
  ↓
Keep/revert
```

Record meaningful optimizations in:

```text id="9akmgi"
docs/performance.md
```

---

# 22. Stage 18 — Final Documentation

Complete:

```text id="c2znq8"
README.md
docs/architecture.md
docs/requirements.md
docs/event-schema.md
docs/implementation-plan.md
docs/decisions.md
docs/failure-modes.md
docs/performance.md
docs/implementation-status.md
```

README should include:

- project overview
- architecture
- quick start
- service descriptions
- Kafka topics
- Redis schema
- API
- WebSocket protocol
- statistical model
- DLQ
- failure behavior
- observability
- benchmark results
- limitations
- future work

---

# 23. Stage Dependencies

The dependency graph is:

```text id="wyu1v7"
Stage 0
  │
  ▼
Stage 1
  │
  ▼
Stage 2
  │
  ├───────────────► Stage 3
  │                    │
  │                    ▼
  └──────────────► Stage 4
                       │
                       ▼
                    Stage 5
                       │
                       ▼
                    Stage 6
                       │
                       ▼
                    Stage 7
                       │
                       ▼
                    Stage 8
                       │
             ┌─────────┴─────────┐
             ▼                   ▼
          Stage 9             Stage 11
             │                   │
             ▼                   ▼
          Stage 10            Stage 12
                                 │
                                 ▼
                              Stage 13

Stage 14 can begin once the relevant services exist.

Stage 15 requires the core pipeline.

Stage 16 requires a functioning end-to-end system.

Stage 17 requires benchmark results.

Stage 18 follows the completed implementation.
```

---

# 24. Agent Instructions for Each Stage

Before beginning a stage:

```text id="y1b6n7"
1. Read AGENTS.md.
2. Read requirements.md.
3. Read architecture.md.
4. Read event-schema.md.
5. Read this implementation plan.
6. Read implementation-status.md.
7. Inspect existing source code.
```

Then:

```text id="2lq3v1"
8. Implement only the requested stage.
9. Add tests.
10. Run tests.
11. Start affected services if necessary.
12. Verify actual behavior.
13. Fix discovered problems.
14. Update documentation.
15. Update implementation-status.md.
```

Do not automatically implement later stages.

---

# 25. Stage Completion Format

When completing a stage, update:

```text id="zw5w0t"
docs/implementation-status.md
```

Use:

```markdown
## Stage N — Name

Status: COMPLETE

Implemented:
- ...

Tests:
- ...

Verification:
- ...

Known limitations:
- ...

Files changed:
- ...
```

If incomplete:

```markdown
Status: PARTIAL
```

Never mark a stage complete if its acceptance tests fail.

---

# 26. Implementation Priority

When trade-offs are necessary, prioritize:

```text id="5gyx7r"
1. Correctness
2. Reliability
3. Testability
4. Observability
5. Maintainability
6. Performance
7. Convenience
```

Do not sacrifice correctness for a benchmark number.

---

# 27. Definition of Complete Project

The project is complete when:

```text id="jzv8zr"
Market Simulator
       ↓
WebSocket
       ↓
Feed Gateway
       ↓
Kafka
       ↓
Stream Processor
       ↓
Statistics
       ↓
Redis
       ↓
API
       ↓
Frontend
```

works end-to-end and the system additionally demonstrates:

```text id="8m5mgl"
DLQ
Replay
Failure recovery
Metrics
Grafana
Load testing
Latency measurement
Documentation
```

The final implementation must be reproducible using Docker Compose and must be supported by automated tests and measured demonstrations.