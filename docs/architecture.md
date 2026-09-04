# System Architecture

## Fault-Tolerant Real-Time Market Data Streaming Platform

**Version:** 1.0  
**Status:** Draft

---

# 1. Architecture Overview

The platform is a real-time event-driven system composed of independently deployable services connected through WebSockets, Kafka, Redis, and HTTP/WebSockets.

The architecture is intentionally designed around the following separation of responsibilities:

```text
                         EXTERNAL FEED
                              │
                              │ WebSocket
                              ▼
                    ┌────────────────────┐
                    │   Feed Gateway     │
                    │                    │
                    │ Connect            │
                    │ Reconnect          │
                    │ Validate            │
                    │ Normalize          │
                    └─────────┬──────────┘
                              │
                              │ MarketEvent
                              ▼
                    ┌────────────────────┐
                    │       KAFKA        │
                    │                    │
                    │ market.ticks       │
                    │ market.signals     │
                    │ market.dlq         │
                    └─────────┬──────────┘
                              │
                              │ MarketEvent
                              ▼
                    ┌────────────────────┐
                    │ Stream Processor   │
                    │                    │
                    │ Stateful processing │
                    │ Returns             │
                    │ Volatility          │
                    │ Anomaly detection   │
                    └─────────┬──────────┘
                              │
                    ┌─────────┴─────────┐
                    │                   │
                    ▼                   ▼
             ┌──────────────┐    ┌───────────────┐
             │    REDIS     │    │ market.signals│
             │              │    │    Kafka      │
             │ latest state │    │               │
             │ metrics      │    │ anomaly events│
             └──────┬───────┘    └───────┬───────┘
                    │                    │
                    └─────────┬──────────┘
                              ▼
                       ┌─────────────┐
                       │ API Service │
                       │             │
                       │ REST        │
                       │ WebSocket   │
                       └──────┬──────┘
                              │
                              ▼
                       ┌─────────────┐
                       │  Frontend   │
                       └─────────────┘


              ┌────────────────────────────┐
              │ Observability              │
              │                            │
              │ Prometheus → Grafana       │
              │ Structured application log │
              └────────────────────────────┘
```

---

# 2. Architectural Principles

## 2.1 Event-Driven Architecture

Services should communicate asynchronously wherever possible.

The primary data path is:

```text
WebSocket
   ↓
Kafka
   ↓
Processor
   ↓
Redis / Kafka
```

Services should not establish unnecessary direct service-to-service dependencies.

---

## 2.2 Kafka as Durable Event Backbone

Kafka provides:

- buffering
- durability
- decoupling
- consumer groups
- replay
- partitioning
- failure recovery

Kafka is therefore the primary event transport.

---

## 2.3 Redis as Materialized State

Redis provides low-latency access to:

- latest market state
- derived metrics
- latest signals

Redis is not the historical source of truth.

Conceptually:

```text
Kafka event history
        ↓
   Stream Processor
        ↓
Redis materialized view
```

---

## 2.4 Partition by Instrument

Kafka messages in `market.ticks` shall use:

```text
message key = symbol
```

This means events for the same symbol are assigned to the same partition.

Example:

```text
AAPL → partition 0
AAPL → partition 0
AAPL → partition 0

NVDA → partition 4
NVDA → partition 4

MSFT → partition 2
MSFT → partition 2
```

Kafka does not provide global ordering across partitions.

The system only relies on ordering within a partition.

---

# 3. Service Architecture

The system contains the following services:

```text
market-simulator
feed-gateway
stream-processor
api
dlq-replayer
frontend
```

Infrastructure:

```text
Kafka
Redis
Prometheus
Grafana
```

---

# 4. Market Simulator

## Responsibility

Simulate an external live market-data provider.

It should behave like an external dependency rather than directly inserting events into Kafka.

### Input

Configuration.

### Output

WebSocket market events.

```text
Market Simulator
       │
       │ WebSocket
       ▼
Feed Gateway
```

### Must provide

- configurable symbols
- configurable event rate
- realistic price movement
- volatility scenarios
- duplicate events
- out-of-order events
- malformed events
- connection interruption scenarios

---

# 5. Feed Gateway

## Responsibility

Bridge the external WebSocket feed into Kafka.

```text
External WebSocket
        ↓
Feed Gateway
        ↓
Kafka
```

### Responsibilities

- establish connection
- maintain connection
- heartbeat
- detect stale connection
- reconnect
- resubscribe
- parse messages
- validate payload
- normalize payload
- add ingestion timestamp
- publish canonical event

### Must not

- calculate volatility
- maintain rolling statistical state
- write market state to Redis
- serve frontend requests

This keeps ingestion lightweight.

---

# 6. Kafka Architecture

Kafka is the central asynchronous communication layer.

## 6.1 Topics

### `market.ticks`

Primary normalized market-event stream.

Producer:

```text
feed-gateway
```

Consumers:

```text
stream-processor
```

---

### `market.signals`

Generated statistical signals.

Producer:

```text
stream-processor
```

Consumers:

```text
api
future analytics consumers
```

---

### `market.dlq`

Permanently failed messages.

Producer:

```text
feed-gateway / stream-processor
```

Consumer:

```text
dlq-replayer
```

---

# 7. Kafka Partitioning

Initial recommendation:

```text
market.ticks = 6–12 partitions
```

The exact number should be configurable.

The key must be:

```text
symbol
```

Example:

```text
Producer
   │
   ├── AAPL → partition 2
   ├── MSFT → partition 4
   ├── NVDA → partition 1
   ├── AAPL → partition 2
   └── NVDA → partition 1
```

This provides per-symbol ordering.

---

# 8. Consumer Group Architecture

The primary processing group is:

```text
market-processor
```

Example:

```text
                 market.ticks
                       │
            ┌──────────┼──────────┐
            ▼          ▼          ▼
       Processor 1 Processor 2 Processor 3
```

Kafka assigns partitions to consumers.

If a consumer fails:

```text
Processor 2
     X
     │
     ▼
Kafka rebalance
     │
     ▼
another processor
```

The affected partitions are reassigned.

---

# 9. Stream Processor Architecture

The Stream Processor is stateful.

```text
Kafka
  │
  ▼
Consumer
  │
  ▼
Validation
  │
  ▼
Deduplication / ordering checks
  │
  ▼
Per-symbol state
  │
  ├───────────────┐
  ▼               ▼
Statistics      Redis
  │
  ▼
Signal detector
  │
  ▼
market.signals
```

---

# 10. Processor State

For each symbol maintain:

```text
last_price
previous_price
recent_returns
rolling_mean
rolling_variance
rolling_volatility
rolling_volume
last_event_time
last_provider_sequence
```

The implementation should keep this state in memory for low processing latency.

---

# 11. Event Processing Sequence

For each event:

```text
1. Consume event
       ↓
2. Validate
       ↓
3. Check duplicate
       ↓
4. Check ordering
       ↓
5. Update per-symbol state
       ↓
6. Calculate return
       ↓
7. Update rolling statistics
       ↓
8. Calculate anomaly score
       ↓
9. Update Redis
       ↓
10. Generate signal if necessary
       ↓
11. Publish signal
       ↓
12. Commit Kafka offset
```

The precise ordering of Redis update, signal publication and offset commit must be implemented consistently and documented.

---

# 12.1 Duplicate Processing

Because the system uses at-least-once semantics, an event may be processed more than once.

Example:

```text
event 100
event 101
event 101
event 102
```

The processor must detect the duplicate and prevent it from corrupting state.

The preferred identity is:

```text
event_id
```

with provider sequence information used as additional context.

---

# 12.2 Out-of-Order Processing

The processor should compare:

```text
current provider_sequence
```

against:

```text
last provider_sequence
```

Example:

```text
100
101
102
100   ← out of order
```

Record the anomaly.

The initial implementation should prioritize detecting and measuring out-of-order events rather than implementing a complex event-time buffering system.

---

# 13. Statistical Processing

The processor calculates log returns:

\[
r_t = \ln(P_t/P_{t-1})
\]

Then maintains a rolling distribution.

For a window:

\[
N
\]

calculate:

\[
\mu_t = mean(r)
\]

and:

\[
\sigma_t = std(r)
\]

Then:

\[
z_t = \frac{r_t-\mu_t}{\sigma_t}
\]

If:

\[
|z_t| \geq threshold
\]

generate:

```text
VOLATILITY_SPIKE
```

The threshold is configurable.

Default:

```text
3.0
```

---

# 14. Redis Architecture

Redis contains the current materialized state.

Recommended structures:

```text
market:{symbol}
metrics:{symbol}
signal:{symbol}
```

Example:

```text
market:AAPL
```

contains:

```text
price
quantity
event_time
change_pct
updated_at
```

Example:

```text
metrics:AAPL
```

contains:

```text
volatility
z_score
rolling_volume
updated_at
```

Example:

```text
signal:AAPL
```

contains the latest signal.

---

# 15. Redis Access Pattern

The API should perform simple low-latency reads:

```text
Frontend
   ↓
API
   ↓
Redis
```

The API should not calculate rolling volatility.

The API should not consume raw market events merely to answer ordinary current-state requests.

---

# 16. API Architecture

The API service provides two interfaces.

### REST

For snapshots:

```text
GET /api/v1/market
GET /api/v1/market/{symbol}
GET /api/v1/market/{symbol}/metrics
GET /api/v1/market/{symbol}/signal
```

### WebSocket

For live updates:

```text
/ws/market
```

---

# 17. API WebSocket Architecture

The frontend connects to:

```text
Frontend
    │
    │ WebSocket
    ▼
API
```

The client sends:

```json
{
  "action": "subscribe",
  "symbols": ["AAPL", "NVDA"]
}
```

The API then sends relevant updates.

The initial implementation may use Redis-backed state and an appropriate update mechanism.

If the API requires direct consumption of `market.signals`, it should use its own Kafka consumer group.

It must not interfere with the Stream Processor consumer group.

---

# 18. Frontend Architecture

The frontend has no direct connection to Kafka or Redis.

```text
Frontend
   │
   ├── REST → API
   │
   └── WS → API
```

The frontend is responsible for:

- presentation
- user interaction
- chart rendering
- subscription management
- connection state

It is not responsible for:

- market calculations
- volatility calculations
- persistence
- event ordering
- anomaly detection

---

# 19. Dead Letter Architecture

Permanent failures follow:

```text
                 Market Event
                      │
                      ▼
                 Processing
                      │
             ┌────────┴────────┐
             │                 │
          success           failure
             │                 │
             ▼                 ▼
        normal path          retry
                               │
                        ┌──────┴──────┐
                        │             │
                     success       permanent
                        │             │
                        ▼             ▼
                                   market.dlq
```

The DLQ must preserve enough metadata to diagnose the failure.

---

# 20. DLQ Replay Architecture

```text
market.dlq
     │
     ▼
DLQ Replayer
     │
     │ repaired/replayed event
     ▼
market.ticks
     │
     ▼
Stream Processor
```

The replayer must not directly write to Redis.

This ensures replayed events pass through normal processing logic.

---

# 21. Failure Isolation

A failure in one component should not unnecessarily propagate to unrelated components.

### Example

Malformed event:

```text
Bad Event
   ↓
Validation failure
   ↓
DLQ
```

while:

```text
Good Event
   ↓
Kafka
   ↓
Processor
```

continues normally.

---

# 22. WebSocket Failure Recovery

When the upstream feed fails:

```text
Feed Gateway
     │
     X
     │
     ▼
Detect disconnect
     │
     ▼
Exponential backoff
     │
     ▼
Reconnect
     │
     ▼
Resubscribe
     │
     ▼
Resume ingestion
```

The gateway must expose reconnect metrics.

---

# 23. Processor Failure Recovery

Suppose:

```text
Processor A
    X
```

Kafka retains events.

A replacement processor joins the same consumer group.

Kafka rebalances:

```text
Kafka
 │
 ├── partitions → Processor B
 ├── partitions → Processor C
 └── affected partitions → Processor D
```

Processing resumes from committed offsets.

---

# 24. Redis Failure

Redis is not the durable event source.

During Redis failure:

```text
Processor
   │
   ├── Kafka consumption
   │
   └── Redis update fails
```

The implementation must make the behavior explicit.

The preferred design is:

- detect Redis failure
- expose metrics
- avoid silently losing errors
- retry according to configured policy
- ensure event-processing semantics remain consistent

The exact offset-commit behavior must be tested.

---

# 25. Redis State Reconstruction

Redis should be reconstructable from Kafka.

Conceptually:

```text
Kafka
 │
 │ replay
 ▼
Stream Processor
 │
 ▼
Redis
```

This makes Redis disposable.

The system should document the procedure for rebuilding state.

---

# 26. Observability Architecture

Every service exposes metrics.

```text
Services
   │
   │ /metrics
   ▼
Prometheus
   │
   ▼
Grafana
```

Metrics should cover:

### Ingestion

```text
events received
invalid events
reconnects
ingestion latency
```

### Kafka

```text
producer rate
consumer rate
consumer lag
errors
```

### Processing

```text
processing rate
processing latency
signals
duplicates
out-of-order events
errors
```

### Redis

```text
operation latency
errors
```

---

# 27. End-to-End Latency

Each event should contain timestamps allowing the system to calculate:

```text
T0 = provider event time
T1 = gateway receive time
T2 = Kafka/processor receive time
T3 = processing completion
T4 = Redis update
T5 = frontend receive
```

Potential measurements:

```text
ingestion latency = T1 - T0

processing latency = T3 - T2

Redis update latency = T4 - T3

end-to-end latency = T5 - T0
```

The exact timestamp definitions should be finalized in the event-schema documentation.

---

# 28. Scaling Architecture

The Stream Processor is the primary horizontally scalable component.

Example:

```text
              market.ticks
                   │
       ┌───────────┼───────────┐
       ▼           ▼           ▼
 Processor 1   Processor 2   Processor 3
```

Increasing Kafka partitions allows more parallel processing.

The architecture should not require all symbols to be processed by a single process.

---

# 29. Backpressure

When incoming traffic exceeds processing capacity:

```text
Producer rate
     │
     ▼
   Kafka
     │
     │ backlog
     ▼
Consumer
```

Kafka acts as the durable buffer.

The system should monitor consumer lag.

Example:

```text
Incoming: 100k/sec
Processing: 70k/sec

Lag increases
```

When processing capacity increases:

```text
Processing: 150k/sec

Lag decreases
```

This behavior should be demonstrated through load testing.

---

# 30. Deployment Architecture

The initial deployment target is Docker Compose.

```text
docker-compose
│
├── kafka
├── redis
├── prometheus
├── grafana
│
├── market-simulator
├── feed-gateway
├── stream-processor
├── api
├── dlq-replayer
└── frontend
```

Each application service should have its own container.

---

# 31. Network Architecture

Internal services communicate over the Docker Compose network.

Conceptually:

```text
                    Docker Network

Simulator ──WS──► Gateway
                    │
                    │ Kafka
                    ▼
                  Kafka
                    │
                    ▼
                Processor
                    │
                    ├── Redis
                    │
                    └── Kafka signals
                              │
                              ▼
                             API
                              │
                         ┌────┴────┐
                         │         │
                       REST       WS
                         │         │
                         └────┬────┘
                              ▼
                           Browser
```

Infrastructure ports should only be exposed externally when needed for development or observability.

---

# 32. Service Boundaries

| Service | Owns | Does Not Own |
|---|---|---|
| Market Simulator | Simulated feed | Kafka state |
| Feed Gateway | Feed connectivity | Analytics |
| Stream Processor | Streaming state + analytics | HTTP API |
| Redis | Materialized state | Event history |
| API | Client access | Statistical calculations |
| DLQ Replayer | Failed-event replay | Normal processing |
| Frontend | Presentation | Backend state |

---

# 33. Data Ownership

```text
Kafka
→ durable event streams

Stream Processor
→ transient analytical state

Redis
→ current materialized state

API
→ client-facing access

Frontend
→ UI state
```

No service should create a second competing source of truth.

---

# 34. Failure Boundaries

The architecture should treat these as separate failure domains:

```text
External Feed
     │
     ▼
Feed Gateway
     │
     ▼
Kafka
     │
     ▼
Processor
     │
     ├── Redis
     │
     └── Signals
             │
             ▼
            API
             │
             ▼
          Frontend
```

A failure in one component should have a clearly defined impact on the rest.

---

# 35. Architectural Guarantees

The initial architecture intends to provide:

### Guaranteed / designed for

- per-partition Kafka ordering
- per-symbol partition affinity
- durable Kafka buffering
- at-least-once processing
- duplicate tolerance
- malformed-message isolation
- processor restart recovery
- WebSocket reconnection
- Redis state reconstruction
- observable processing latency

### Not guaranteed

- global event ordering
- exactly-once processing
- sub-millisecond browser end-to-end latency
- zero message duplication
- zero message loss under arbitrary infrastructure failure
- exchange-grade trading infrastructure performance

These distinctions must remain explicit in documentation.

---

# 36. Security Boundary

The browser communicates only with the API.

```text
Browser
   │
   ▼
API
```

The browser must never require direct access to:

```text
Kafka
Redis
Prometheus
```

Infrastructure services should remain internal wherever possible.

---

# 37. Future Extensions

The architecture should leave room for:

```text
Real Market Provider
        ↓
Additional Feed Gateways

Additional Analytics
        ↓
market.analytics.*

Historical Storage
        ↓
ClickHouse / TimescaleDB / Data Lake

Advanced Models
        ↓
ML / change-point detection

Cloud Deployment
        ↓
Kubernetes
```

These are not part of the initial implementation.

---

# 38. Architectural Decision Summary

The system intentionally uses:

```text
WebSocket
→ efficient live feed ingestion

Kafka
→ durable, partitioned event backbone

Redis
→ low-latency materialized state

Python
→ rapid development + statistical processing

FastAPI
→ HTTP/WebSocket API

React
→ live dashboard

Prometheus/Grafana
→ observability

Docker Compose
→ reproducible local deployment
```

The architecture prioritizes **correctness, observability, recoverability and measurable performance** over premature optimization.