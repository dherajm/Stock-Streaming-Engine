# AGENTS.md

## Project

**Fault-Tolerant Real-Time Market Data Streaming Platform**

This repository implements a low-latency distributed streaming platform for ingesting live market data, processing it in real time, maintaining low-latency materialized state, detecting statistical volatility anomalies, and exposing the results through a live API and dashboard.

The primary engineering objective is to demonstrate:

- high-throughput event ingestion
- WebSocket connection management
- Kafka-based durable event streaming
- partition-aware processing
- stateful stream processing
- Redis materialized views
- statistical anomaly detection
- at-least-once processing
- duplicate and out-of-order event handling
- dead-letter queues
- replay/recovery
- observability
- measurable latency
- horizontal scalability
- failure recovery

This is a distributed-systems project with a frontend, not primarily a frontend project.

---

# 1. Authoritative Architecture

The intended logical data flow is:

```text
Market Data Simulator
        │
        │ WebSocket
        ▼
Feed Gateway
        │
        │ canonical MarketEvent
        ▼
Kafka: market.ticks
        │
        ▼
Stream Processor
        │
        ├──────────────► Redis
        │                materialized state
        │
        └──────────────► Kafka: market.signals
                              │
                              ▼
                         API / WebSocket
                              │
                              ▼
                           Frontend
```

Permanent processing failures follow:

```text
Event
  │
  ▼
Validation / Processing
  │
  ├── success ───────────────► normal processing
  │
  └── permanent failure
              │
              ▼
          Kafka: market.dlq
              │
              ▼
          DLQ Replayer
              │
              ▼
          Kafka: market.ticks
```

---

# 2. Architectural Principles

These principles are mandatory unless an architectural decision is explicitly changed and documented.

### 2.1 Kafka is the durable event backbone

Kafka is the authoritative stream of market events.

Redis must not become the canonical historical datastore.

### 2.2 Redis is a materialized view

Redis stores current/derived state for low-latency access.

The system must conceptually be capable of rebuilding Redis state by replaying Kafka events.

### 2.3 Partition by symbol

Kafka messages in `market.ticks` must use:

```text
key = symbol
```

This preserves ordering for events belonging to the same instrument while allowing different instruments to be processed concurrently.

### 2.4 At-least-once processing

The system should use at-least-once delivery/processing semantics.

Do not claim exactly-once semantics unless they are explicitly implemented and verified.

Processing must therefore tolerate duplicate events.

### 2.5 Keep ingestion lightweight

The Feed Gateway is responsible for:

- WebSocket connectivity
- reconnection
- heartbeat handling
- parsing
- validation
- normalization
- Kafka publishing

It must not perform expensive statistical calculations.

### 2.6 Statistical processing belongs in the Stream Processor

Rolling statistics, volatility calculations, anomaly detection, and signal generation belong in the Stream Processor.

### 2.7 Permanent failures must not block healthy traffic

Malformed or permanently invalid events must eventually be routed to the DLQ rather than blocking the stream indefinitely.

### 2.8 Measure performance

Never claim:

- sub-millisecond latency
- high throughput
- scalability
- fault tolerance

without measurements or tests supporting the claim.

Report latency using at least:

```text
p50
p95
p99
```

where applicable.

---

# 3. Technology Defaults

Unless there is a documented reason to change them:

### Backend

- Python 3.12+
- asyncio
- FastAPI
- Pydantic
- WebSockets
- aiokafka or an appropriate Kafka client
- redis-py asyncio support
- NumPy where useful

### Infrastructure

- Apache Kafka
- Redis
- Prometheus
- Grafana
- Docker Compose

### Frontend

- React
- TypeScript
- Vite or Next.js
- WebSocket client
- charting library appropriate for real-time data

### Testing

- pytest
- pytest-asyncio
- integration tests
- load testing tools as appropriate

---

# 4. Repository Rules

Before modifying the repository:

1. Inspect the existing structure.
2. Read the relevant documentation.
3. Read `docs/implementation-status.md`.
4. Understand existing functionality.
5. Avoid rewriting working components unnecessarily.

Do not assume the repository is empty.

---

# 5. Incremental Development

The project must be implemented incrementally.

Do not attempt to implement the entire platform in one uncontrolled change.

The broad implementation sequence is:

```text
1. Repository and infrastructure
2. Market simulator
3. Event schemas
4. Feed Gateway
5. Kafka integration
6. Stream Processor
7. Redis materialization
8. Statistical engine
9. Signal generation
10. DLQ
11. DLQ replay
12. REST API
13. API WebSocket
14. Frontend
15. Observability
16. Failure testing
17. Load testing
18. Performance optimization
```

Each stage should have a clear completion criterion.

---

# 6. Test Before Moving Forward

After every meaningful implementation stage:

1. Run unit tests.
2. Run relevant integration tests.
3. Start the affected services.
4. Inspect logs.
5. Verify actual behavior.
6. Fix failures.
7. Update `docs/implementation-status.md`.

Do not mark a feature complete merely because its code exists.

It must be tested.

---

# 7. Source of Truth Hierarchy

Use the following hierarchy when determining intended behavior:

```text
1. Explicit project requirements
2. Architectural decisions in docs/decisions.md
3. Event contracts in docs/event-schema.md
4. Architecture in docs/architecture.md
5. Implementation plan
6. Existing tests
7. Existing implementation
```

If two documents contradict each other:

- do not silently choose one
- identify the conflict
- determine the correct behavior
- update the relevant documentation
- then implement

---

# 8. Event Contracts

Services must communicate through explicit schemas.

Do not casually pass arbitrary dictionaries between services.

Market events and signal events must have:

- versioned schemas
- explicit field definitions
- validation
- UTC timestamps
- unique event identifiers

See:

```text
docs/event-schema.md
```

for authoritative schemas.

---

# 9. Error Handling

Do not silently swallow errors.

Avoid patterns such as:

```python
try:
    ...
except Exception:
    pass
```

Instead:

- catch expected exceptions
- log useful context
- expose appropriate metrics
- retry transient failures
- route permanent message failures to the DLQ
- allow unrecoverable service failures to surface

---

# 10. Configuration

Infrastructure and behavior must be configurable.

Use environment variables for:

- Kafka connection
- Redis connection
- topic names
- consumer groups
- partition counts
- simulator event rate
- volatility parameters
- logging level
- service ports

Provide:

```text
.env.example
```

Never commit secrets.

---

# 11. Observability

All services should provide appropriate:

- structured logs
- Prometheus metrics
- health endpoints where applicable

Important measurements include:

```text
events received
events produced
events consumed
processing errors
DLQ events
duplicates
out-of-order events
consumer lag
WebSocket reconnects
Redis latency
processing latency
end-to-end latency
```

---

# 12. Performance

Performance optimization must be measurement-driven.

Do not prematurely optimize.

When investigating performance:

1. Establish a baseline.
2. Identify the bottleneck.
3. Make one meaningful change.
4. Benchmark again.
5. Record the result.

Do not fabricate benchmark numbers.

---

# 13. Reliability

The system must be designed to tolerate:

- WebSocket disconnections
- temporary Kafka failures
- processor restarts
- Redis outages
- malformed events
- duplicate events
- out-of-order events
- traffic bursts

Failure behavior must be documented and tested.

---

# 14. Security

Even though this is initially a local development project:

- never hard-code credentials
- never commit secrets
- validate external input
- validate WebSocket messages
- validate API parameters
- do not expose unnecessary infrastructure ports in production configurations
- keep configuration separate from code

---

# 15. Do Not Overengineer

Do not introduce:

- Kubernetes
- service meshes
- unnecessary databases
- unnecessary microservices
- cloud infrastructure
- distributed locks without a demonstrated requirement

unless the project requirements later justify them.

Docker Compose is sufficient for the initial system.

Prefer a small number of well-defined services.

---

# 16. Market Data Simulator

The simulator is an intentional part of the architecture.

Do not remove it simply because a real market-data provider could be used.

The simulator allows deterministic testing of:

- normal traffic
- high throughput
- volatility spikes
- volume anomalies
- duplicate messages
- out-of-order messages
- malformed messages
- connection failures
- traffic bursts

A real external market-data provider can be added later as another Feed Gateway input.

---

# 17. Statistical Model

The initial volatility model should be simple and explainable.

Use:

```text
log returns
rolling mean
rolling standard deviation
z-score
```

with configurable parameters.

Do not introduce machine learning unless explicitly requested.

The first objective is to build a correct and measurable streaming system.

---

# 18. API and Frontend

The API should consume the materialized state rather than becoming another source of truth.

The frontend is a visualization and interaction layer.

Do not put business-critical market processing in the browser.

The frontend should not communicate directly with Kafka or Redis.

---

# 19. Documentation

Keep documentation synchronized with implementation.

Important files:

```text
README.md
docs/architecture.md
docs/requirements.md
docs/event-schema.md
docs/implementation-plan.md
docs/decisions.md
docs/implementation-status.md
docs/performance.md
docs/failure-modes.md
```

When an architectural decision changes, document it.

When an implementation stage is completed, update the status.

---

# 20. Agent Behavior

When asked to implement a feature:

1. Determine which architectural component owns the feature.
2. Inspect existing code.
3. Inspect relevant documentation.
4. Identify dependencies.
5. Make the smallest coherent implementation.
6. Add or update tests.
7. Run tests.
8. Verify integration behavior where applicable.
9. Update documentation.
10. Update implementation status.

Do not make unrelated refactors during feature work.

---

# 21. Handling Ambiguity

If a requirement is genuinely ambiguous and the choice could affect architecture, data contracts, reliability, or correctness:

- stop before making a major assumption
- explain the ambiguity
- propose the preferred option
- document the decision

For minor implementation details, choose a sensible conventional solution and document it if it materially affects the system.

---

# 22. Completion Standard

A feature is complete only when:

```text
implemented
+
tested
+
integrated
+
documented
```

Code that merely compiles is not considered complete.

The ultimate objective is a reproducible system that can be started locally and whose behavior can be demonstrated through tests, metrics, and failure scenarios.