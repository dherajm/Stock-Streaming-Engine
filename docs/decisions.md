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