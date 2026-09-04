# Requirements Specification

## Fault-Tolerant Real-Time Market Data Streaming Platform

**Document status:** Draft v1.0  
**Purpose:** Define the functional and non-functional requirements of the platform.

---

# 1. Purpose

The system shall ingest live market-data events, process them in real time, maintain low-latency current market state, detect statistically significant volatility events, and expose the resulting information to users through a live dashboard.

The platform shall also demonstrate resilience against:

- network interruptions
- malformed data
- duplicate events
- out-of-order events
- processing failures
- cache failures
- traffic bursts

The system is intended primarily as a **distributed streaming and systems-engineering project**.

It is not intended to execute trades or provide investment advice.

---

# 2. Scope

## 2.1 In Scope

The first version shall include:

- market-data simulation
- WebSocket ingestion
- feed connection management
- message validation
- message normalization
- Kafka event streaming
- partitioned event processing
- per-symbol state management
- rolling statistical calculations
- volatility anomaly detection
- Redis materialized state
- REST API
- WebSocket API
- real-time frontend dashboard
- Dead Letter Queue
- DLQ replay
- structured logging
- Prometheus metrics
- Grafana dashboards
- integration testing
- failure testing
- load testing
- latency measurement
- architecture documentation

## 2.2 Out of Scope

The first version shall NOT include:

- trade execution
- brokerage integration
- portfolio management
- investment recommendations
- order management
- high-frequency trading strategies
- real-money trading
- Kubernetes deployment
- cloud deployment
- multi-region replication
- complex machine-learning models
- persistent historical analytics database

These may be considered future extensions.

---

# 3. Users

The primary users are:

### Developer / Operator

Needs to:

- start the system
- inspect system health
- inspect market data
- observe Kafka lag
- inspect failures
- inspect DLQ events
- replay failed events
- run load tests
- evaluate system performance

### Dashboard User

Needs to:

- view live market prices
- select instruments
- view price changes
- view volatility
- see anomaly signals
- see live updates
- see connection/system status

---

# 4. System Components

The system shall consist of the following logical components:

```text id="xxgqiy"
Market Data Simulator
        ↓
WebSocket
        ↓
Feed Gateway
        ↓
Kafka
        ↓
Stream Processor
        ↓
 ┌──────┴──────┐
 ↓             ↓
Redis       Kafka Signals
 ↓             ↓
 └──────┬──────┘
        ↓
       API
        ↓
    Frontend
```

Permanent message-processing failures shall follow:

```text id="z4v5qy"
Message
   ↓
Validation / Processing
   ↓
Failure
   ↓
Retry
   ↓
Permanent failure
   ↓
Kafka DLQ
   ↓
Replay Tool
```

---

# 5. Market Data Requirements

## REQ-MKT-001 — Instrument Support

The simulator shall support multiple instruments.

The initial dataset should include at least:

```text id="3f13uk"
AAPL
MSFT
NVDA
GOOG
AMZN
TSLA
META
AMD
```

The instrument list shall be configurable.

---

## REQ-MKT-002 — Trade Events

The simulator shall generate market trade events containing at least:

- symbol
- exchange
- price
- quantity
- event timestamp
- provider sequence number
- event identifier

---

## REQ-MKT-003 — Configurable Event Rate

The simulator shall allow the event generation rate to be configured.

Examples:

```text id="y8bdj7"
1,000 events/sec
10,000 events/sec
50,000 events/sec
100,000 events/sec
```

The system shall not assume that all environments can sustain the highest rate.

---

## REQ-MKT-004 — Realistic Price Movement

Normal market events shall produce small randomized price movements rather than completely random unrelated prices.

The simulator should maintain a current price for each instrument.

---

## REQ-MKT-005 — Volatility Scenarios

The simulator shall be capable of generating sudden price movements.

Example:

```text id="iqq0sa"
normal
normal
normal
normal
large movement
large movement
normal
```

This allows the statistical detection system to be tested deterministically.

---

## REQ-MKT-006 — Volume Anomalies

The simulator should be capable of generating unusually large quantities.

---

## REQ-MKT-007 — Duplicate Events

The simulator shall optionally generate duplicate events.

The duplication rate shall be configurable.

---

## REQ-MKT-008 — Out-of-Order Events

The simulator shall optionally generate events whose provider sequence numbers arrive out of order.

---

## REQ-MKT-009 — Malformed Events

The simulator shall optionally generate malformed payloads.

Examples:

```json id="t6g7xh"
{
  "symbol": null,
  "price": "INVALID"
}
```

or:

```json id="j14ovq"
{
  "symbol": "AAPL",
  "price": -50
}
```

or messages with missing required fields.

---

# 6. WebSocket Requirements

## REQ-WS-001 — WebSocket Feed

The market simulator shall expose a WebSocket endpoint.

The Feed Gateway shall connect to it as a client.

---

## REQ-WS-002 — Connection Management

The Feed Gateway shall detect connection failures.

---

## REQ-WS-003 — Automatic Reconnection

The Feed Gateway shall automatically reconnect after connection loss.

Reconnection should use exponential backoff with jitter.

---

## REQ-WS-004 — Resubscription

After reconnecting, the gateway shall restore the required instrument subscriptions.

---

## REQ-WS-005 — Heartbeat

The system shall detect stale WebSocket connections using an appropriate heartbeat/ping mechanism.

---

## REQ-WS-006 — Connection Metrics

The gateway shall expose metrics for:

- connection state
- connection attempts
- reconnects
- received events
- invalid events

---

# 7. Event Validation Requirements

## REQ-VAL-001 — Canonical Schema

All downstream services shall consume a canonical market-event schema.

Provider-specific payloads shall not leak into downstream processing.

---

## REQ-VAL-002 — Required Fields

The following fields shall be validated:

```text id="84atbt"
event_id
symbol
event_type
price
quantity
event_time
provider_sequence
schema_version
```

---

## REQ-VAL-003 — Price Validation

Price must be greater than zero.

---

## REQ-VAL-004 — Quantity Validation

Quantity must be greater than zero.

---

## REQ-VAL-005 — Timestamp Validation

Timestamps must be valid UTC timestamps.

---

## REQ-VAL-006 — Invalid Events

Invalid events shall not enter the normal processing pipeline.

They shall follow the configured retry/DLQ path.

---

# 8. Kafka Requirements

## REQ-KAFKA-001 — Durable Event Stream

Kafka shall be used as the durable event backbone.

---

## REQ-KAFKA-002 — Required Topics

The system shall create:

```text id="0k1xnb"
market.ticks
market.signals
market.dlq
```

---

## REQ-KAFKA-003 — Symbol Partitioning

Messages published to `market.ticks` shall use the instrument symbol as the Kafka message key.

---

## REQ-KAFKA-004 — Ordering

The architecture shall preserve ordering for events belonging to the same Kafka partition.

The system shall not assume global ordering across all instruments.

---

## REQ-KAFKA-005 — Consumer Groups

The Stream Processor shall operate using a Kafka consumer group.

Consumer-group behavior shall allow multiple processor instances to share work.

---

## REQ-KAFKA-006 — Consumer Recovery

When a processor instance fails, another instance shall be capable of consuming the affected partitions after Kafka rebalancing.

---

## REQ-KAFKA-007 — At-Least-Once Processing

The initial system shall use at-least-once processing semantics.

The system shall tolerate duplicate processing.

---

# 9. Stream Processing Requirements

## REQ-PROC-001 — Event Consumption

The Stream Processor shall consume validated market events from `market.ticks`.

---

## REQ-PROC-002 — Per-Symbol State

The processor shall maintain state independently for each instrument.

State shall include, where applicable:

- previous price
- latest price
- recent returns
- rolling mean
- rolling volatility
- rolling volume
- latest timestamp
- latest provider sequence

---

## REQ-PROC-003 — Log Returns

The processor shall calculate log returns:

\[
r_t = \ln(P_t/P_{t-1})
\]

---

## REQ-PROC-004 — Rolling Statistics

The processor shall maintain configurable rolling statistics.

The initial implementation should support a configurable observation window.

---

## REQ-PROC-005 — Volatility

The processor shall calculate rolling standard deviation of returns.

---

## REQ-PROC-006 — Z-Score

The processor shall calculate a standardized return score:

\[
z_t = \frac{r_t-\mu_t}{\sigma_t}
\]

where sufficient historical observations exist.

---

## REQ-PROC-007 — Insufficient Data

The system shall not generate volatility alerts before enough observations exist to establish the configured rolling statistics.

---

## REQ-PROC-008 — Volatility Threshold

The anomaly threshold shall be configurable.

The default threshold shall be:

```text id="qg95qz"
|z| >= 3.0
```

---

## REQ-PROC-009 — Signal Generation

When the configured anomaly condition is satisfied, the processor shall generate a signal event.

Initial signal type:

```text id="0v7ldh"
VOLATILITY_SPIKE
```

---

# 10. Signal Requirements

## REQ-SIGNAL-001

Signals shall contain enough information to understand why the signal was generated.

At minimum:

- signal ID
- symbol
- signal type
- price
- return
- rolling volatility
- z-score
- event timestamp
- generation timestamp
- model version

---

## REQ-SIGNAL-002

Signals shall be published to:

```text id="v2u8sk"
market.signals
```

---

## REQ-SIGNAL-003

Signal generation shall be deterministic given the same event sequence and configuration.

---

# 11. Redis Requirements

## REQ-REDIS-001 — Materialized State

Redis shall store current market state and derived metrics for low-latency access.

---

## REQ-REDIS-002 — Redis Is Not Source of Truth

Kafka shall remain the durable event source.

Redis shall not be required for reconstructing historical event data.

---

## REQ-REDIS-003 — Market State

The system shall maintain latest market information per symbol.

Example:

```text id="y4s6xm"
price
quantity
change_pct
event_time
updated_at
```

---

## REQ-REDIS-004 — Metrics

Redis shall maintain derived metrics such as:

```text id="6q6l4g"
volatility
z_score
rolling_volume
updated_at
```

---

## REQ-REDIS-005 — Latest Signal

Redis should maintain the most recent signal for each symbol.

---

## REQ-REDIS-006 — Recovery

Redis state shall be reconstructable from Kafka events by replaying the relevant event stream.

---

# 12. API Requirements

## REQ-API-001 — Health

Provide:

```text id="9c5uhh"
GET /health
```

---

## REQ-API-002 — Readiness

Provide:

```text id="yop1pj"
GET /ready
```

The readiness endpoint should reflect whether required dependencies are available.

---

## REQ-API-003 — Market List

Provide:

```text id="d9xj50"
GET /api/v1/market
```

---

## REQ-API-004 — Market State

Provide:

```text id="w6hy4d"
GET /api/v1/market/{symbol}
```

---

## REQ-API-005 — Metrics

Provide:

```text id="l9b1x8"
GET /api/v1/market/{symbol}/metrics
```

---

## REQ-API-006 — Signal

Provide:

```text id="o4eyb7"
GET /api/v1/market/{symbol}/signal
```

---

# 13. API WebSocket Requirements

## REQ-APIWS-001

Provide a WebSocket endpoint:

```text id="70n9jy"
/ws/market
```

---

## REQ-APIWS-002

Clients shall be able to subscribe to one or more symbols.

Example:

```json id="5z3v0q"
{
  "action": "subscribe",
  "symbols": ["AAPL", "NVDA"]
}
```

---

## REQ-APIWS-003

Clients shall receive market updates without polling.

---

## REQ-APIWS-004

Clients shall receive relevant volatility signals.

---

## REQ-APIWS-005

The API shall support multiple simultaneous clients.

---

# 14. Frontend Requirements

## REQ-UI-001 — Market Table

Display:

- symbol
- price
- percentage change
- volume
- volatility
- status
- last update

---

## REQ-UI-002 — Instrument Detail

Allow the user to select an instrument.

Display:

- latest price
- price change
- volatility
- z-score
- volume
- last update
- connection status

---

## REQ-UI-003 — Price Chart

Display live price history for the selected instrument.

---

## REQ-UI-004 — Volatility Chart

Display rolling volatility.

---

## REQ-UI-005 — Alert Feed

Display recent volatility signals.

---

## REQ-UI-006 — System Status

Display relevant system information such as:

```text id="l68gqn"
WebSocket status
Kafka status
Redis status
event rate
consumer lag
```

---

# 15. Dead Letter Queue Requirements

## REQ-DLQ-001

Permanent processing failures shall be published to:

```text id="e2l8s6"
market.dlq
```

---

## REQ-DLQ-002

DLQ events shall contain:

- original payload
- original topic
- original partition
- original offset
- event ID if available
- error type
- error message
- retry count
- failure timestamp

---

## REQ-DLQ-003

The DLQ shall not prevent valid events from continuing through the system.

---

## REQ-DLQ-004

The system shall distinguish between transient failures and permanent message failures where practical.

---

# 16. DLQ Replay Requirements

## REQ-REPLAY-001

Provide a replay mechanism for DLQ events.

---

## REQ-REPLAY-002

Replay shall publish the event back through Kafka.

It shall not directly manipulate Redis.

---

## REQ-REPLAY-003

Replay shall support identifying an event by its event ID and/or original Kafka location.

---

## REQ-REPLAY-004

Replay operations shall be observable through logs.

---

# 17. Duplicate Event Requirements

## REQ-DUP-001

The processor shall be capable of detecting duplicate events.

---

## REQ-DUP-002

Duplicate events shall not corrupt rolling statistical state.

---

## REQ-DUP-003

The duplicate-detection strategy shall be documented.

---

# 18. Out-of-Order Requirements

## REQ-ORDER-001

The processor shall detect provider sequence numbers that arrive out of order.

---

## REQ-ORDER-002

Out-of-order behavior shall be explicitly defined and documented.

The first implementation should favor correctness and observability over attempting sophisticated event-time reordering.

---

# 19. Fault Tolerance Requirements

## REQ-FAULT-001 — WebSocket Failure

The system shall recover from upstream WebSocket disconnections.

---

## REQ-FAULT-002 — Processor Failure

Kafka shall retain unprocessed events when the Stream Processor is unavailable.

After restart, the processor shall resume consumption according to Kafka offsets.

---

## REQ-FAULT-003 — Redis Failure

Temporary Redis failures shall be observable and handled without silently losing processing errors.

---

## REQ-FAULT-004 — Malformed Events

Malformed events shall not terminate the entire processor.

---

## REQ-FAULT-005 — Traffic Burst

Kafka shall provide buffering when incoming event volume temporarily exceeds processing capacity.

---

# 20. Observability Requirements

## REQ-OBS-001

Each service shall produce structured logs.

---

## REQ-OBS-002

Prometheus metrics shall be exposed.

---

## REQ-OBS-003

The system shall measure:

```text id="q0b0pp"
events received
events produced
events consumed
processing failures
DLQ events
duplicates
out-of-order events
WebSocket reconnects
consumer lag
Redis latency
processing latency
```

---

# 21. Latency Requirements

The system shall capture timestamps sufficient to calculate:

```text id="xy4ngs"
provider event time
gateway ingestion time
Kafka/processing time
Redis update time
client receive time
```

The system shall calculate appropriate latency metrics.

At minimum report:

```text id="3ez0d5"
p50
p95
p99
```

for important processing stages.

---

# 22. Performance Requirements

The system shall support configurable load testing.

The load-testing framework should support progressively increasing rates such as:

```text id="4r35iz"
1k events/sec
10k events/sec
50k events/sec
100k events/sec
```

Actual sustainable throughput shall be measured rather than assumed.

---

# 23. Scalability Requirements

The Stream Processor shall be horizontally scalable through Kafka consumer groups.

Adding processor instances should allow Kafka to distribute partitions among them.

The architecture shall not require a single global processor instance.

---

# 24. Configuration Requirements

The following shall be configurable:

```text id="z8n2ra"
Kafka bootstrap servers
Kafka topics
Kafka partition count
consumer group
Redis URL
simulator event rate
instrument list
volatility window
volatility threshold
logging level
service ports
```

Configuration shall be supplied through environment variables or appropriate configuration files.

---

# 25. Security Requirements

The initial system is a local development environment.

Nevertheless:

- no secrets shall be committed
- external payloads shall be validated
- API input shall be validated
- WebSocket input shall be validated
- infrastructure credentials shall use environment configuration

---

# 26. Non-Functional Requirements

## NFR-001 — Reliability

A single malformed market event must not stop processing of unrelated valid events.

---

## NFR-002 — Recoverability

Kafka must allow the system to resume processing after processor failures.

---

## NFR-003 — Observability

Important failures and performance characteristics must be measurable.

---

## NFR-004 — Maintainability

Services should have clear responsibilities and limited coupling.

---

## NFR-005 — Testability

Core functionality must be testable independently of the full infrastructure.

---

## NFR-006 — Reproducibility

The complete local system should be startable through Docker Compose.

Target command:

```bash
docker compose up --build
```

---

# 27. Initial Acceptance Scenario

A successful end-to-end demonstration should look like:

```text id="wq6c5b"
1. Start Docker Compose.

2. Market simulator begins producing events.

3. Feed Gateway connects through WebSocket.

4. Gateway publishes canonical events to Kafka.

5. Stream Processor consumes events.

6. Processor updates rolling state.

7. Processor writes current state to Redis.

8. Processor detects a simulated volatility spike.

9. Processor publishes a VOLATILITY_SPIKE signal.

10. Redis is updated with the latest metrics.

11. API exposes the state.

12. Frontend receives live updates.

13. Dashboard displays the volatility alert.

14. Prometheus records processing metrics.

15. Grafana displays throughput and latency.

16. Simulate a WebSocket failure.

17. Gateway reconnects.

18. Simulate a malformed event.

19. Event reaches the DLQ.

20. Healthy events continue processing.

21. Stop the processor.

22. Kafka retains events.

23. Restart the processor.

24. Processing resumes.

25. Run a load test.

26. Record actual throughput and p50/p95/p99 latency.
```

---

# 28. Success Criteria

The project is successful when it demonstrates all of the following:

```text
WebSocket ingestion
        +
Kafka durability
        +
partition-aware processing
        +
stateful streaming analytics
        +
Redis low-latency materialization
        +
statistical anomaly detection
        +
DLQ isolation
        +
replay
        +
failure recovery
        +
observability
        +
measured performance
```

The final system should demonstrate not just that data can flow through the architecture, but that the architecture behaves predictably when components fail or traffic increases.