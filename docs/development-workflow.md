# Development Workflow

## Fault-Tolerant Real-Time Market Data Streaming Platform

**Status:** Active

This document defines the standard commands and procedures for developing, testing, running, debugging, and verifying the project.

The implementation agent must prefer these workflows over inventing ad-hoc commands.

---

# 1. Core Principle

Every implementation stage follows:

```text
Read documentation
      ↓
Inspect current code
      ↓
Implement small change
      ↓
Run unit tests
      ↓
Run integration tests when applicable
      ↓
Run service verification
      ↓
Update implementation-status.md
      ↓
Report results
```

Never mark functionality complete based solely on code inspection.

---

# 2. Repository Structure

Expected top-level structure:

```text
.
├── AGENTS.md
├── README.md
├── .env.example
├── .gitignore
├── Makefile
├── services/
├── shared/
├── infrastructure/
├── simulator/
├── frontend/
├── load-tests/
└── docs/
```

The structure may evolve as implementation proceeds, but changes should be justified by the architecture.

---

# 3. Environment Setup

## Python

Use the Python version specified in `AGENTS.md`.

Create an isolated environment:

```bash
python3 -m venv .venv
```

Activate it:

### macOS/Linux

```bash
source .venv/bin/activate
```

### Windows

```powershell
.venv\Scripts\Activate.ps1
```

Install project dependencies using the project's configured dependency manager.

Do not manually install arbitrary packages without updating the project dependency configuration.

---

# 4. Environment Configuration

Maintain:

```text
.env.example
```

Never commit secrets.

Local configuration should be provided through environment variables.

At minimum, configuration should eventually include values for:

```text
KAFKA_BOOTSTRAP_SERVERS
REDIS_URL
KAFKA_TICKS_TOPIC
KAFKA_SIGNALS_TOPIC
KAFKA_DLQ_TOPIC
KAFKA_CONSUMER_GROUP
LOG_LEVEL
```

Additional configuration should be introduced only when required.

---

# 5. Formatting and Linting

The project should expose standard commands through the `Makefile`.

Preferred interface:

```bash
make format
```

```bash
make lint
```

```bash
make test
```

If the project uses different underlying tools, the Makefile should hide that implementation detail.

The agent should use the Makefile commands whenever they exist.

---

# 6. Unit Tests

Run the complete unit-test suite with:

```bash
make test
```

During development, targeted tests may be run directly.

Example:

```bash
pytest path/to/test_file.py
```

A stage must not be considered complete if required tests are failing.

Do not disable or weaken tests merely to make the suite pass.

---

# 7. Docker Compose

Docker Compose is the standard local infrastructure mechanism.

Start infrastructure:

```bash
docker compose up -d
```

View running services:

```bash
docker compose ps
```

View logs:

```bash
docker compose logs
```

Follow a specific service:

```bash
docker compose logs -f <service>
```

Stop services:

```bash
docker compose down
```

Stop and remove persistent volumes when a clean reset is explicitly required:

```bash
docker compose down -v
```

Do not use `down -v` casually because it destroys local persistent data.

---

# 8. Infrastructure Verification

Before testing components that depend on Kafka or Redis:

```bash
docker compose ps
```

Confirm the required services are healthy.

The initial infrastructure includes:

```text
Kafka
Redis
Prometheus
Grafana
```

Kafka topics should include:

```text
market.ticks
market.signals
market.dlq
```

The exact Kafka inspection commands depend on the selected Kafka image/distribution.

The agent should inspect the running environment rather than assuming a particular Kafka CLI path.

---

# 9. Kafka Verification

Kafka verification should establish:

1. Kafka is reachable.
2. Required topics exist.
3. Producers can publish.
4. Consumers can consume.
5. Symbol keys are preserved.
6. Consumer groups behave correctly.

For debugging, inspect:

```text
topic
partition
offset
key
payload
timestamp
consumer group
consumer lag
```

Never manually modify offsets unless the test explicitly requires it.

---

# 10. Redis Verification

Redis verification should establish:

1. Redis is reachable.
2. Keys can be written.
3. Keys can be read.
4. Serialization is correct.
5. Application behavior during Redis failure is observable.

Expected key families eventually include:

```text
market:{symbol}
metrics:{symbol}
signal:{symbol}
```

Do not treat Redis as the historical source of truth.

---

# 11. Running the Full Local System

Once the relevant stages are implemented, the expected local flow is:

```text
Market Simulator
      │
      ▼
WebSocket
      │
      ▼
Feed Gateway
      │
      ▼
Kafka
      │
      ▼
Stream Processor
      │
      ├──────────► Redis
      │
      └──────────► Kafka Signals
                         │
                         ▼
                       API
                         │
                         ▼
                     Frontend
```

Start infrastructure first.

Then start application services using the commands documented by the project.

Do not assume all services should run inside Docker unless the current implementation specifies that.

---

# 12. End-to-End Verification

Once the core pipeline exists, verify:

```text
Simulator
   ↓
WebSocket
   ↓
Gateway
   ↓
market.ticks
   ↓
Processor
   ↓
Redis
```

Then verify:

```text
Market Event
   ↓
Statistics
   ↓
Volatility Detection
   ↓
Signal
   ↓
market.signals
```

Finally verify:

```text
Redis
   ↓
API
   ↓
Frontend
```

An end-to-end test should use a known test scenario so the expected result can be determined.

---

# 13. Clean-State Testing

When reproducibility requires a clean environment:

```bash
docker compose down -v
docker compose up -d
```

Then recreate topics/configuration as required.

Clean-state tests should be performed before declaring major milestones complete.

---

# 14. Debugging Procedure

When something fails:

### Step 1

Determine which boundary failed.

```text
Simulator
WebSocket
Gateway
Kafka producer
Kafka topic
Kafka consumer
Processor
Redis
API
Frontend
```

### Step 2

Inspect logs.

```bash
docker compose logs <service>
```

### Step 3

Check health/dependencies.

### Step 4

Check metrics.

### Step 5

Check Kafka offsets and consumer lag where relevant.

### Step 6

Check Redis state where relevant.

### Step 7

Reproduce with the smallest possible test.

### Step 8

Fix the root cause.

Do not immediately rewrite unrelated components.

---

# 15. WebSocket Debugging

For gateway problems, verify independently:

```text
Can simulator accept a connection?
        ↓
Can gateway establish connection?
        ↓
Are messages received?
        ↓
Are messages valid?
        ↓
Are messages normalized?
        ↓
Are messages published to Kafka?
```

For frontend WebSocket problems:

```text
Can API accept connection?
        ↓
Can client subscribe?
        ↓
Does server acknowledge subscription?
        ↓
Are events available?
        ↓
Are events sent to client?
        ↓
Does frontend render them?
```

---

# 16. Failure Testing

Failure tests must deliberately break components.

Examples:

```text
Stop simulator
Stop gateway
Stop processor
Stop Redis
Restart processor
Restart Redis
Inject malformed event
Inject duplicate event
Inject out-of-order event
Generate burst traffic
```

Record observed behavior.

Do not claim fault tolerance simply because a restart appears to work once.

---

# 17. Performance Testing

Performance tests must be separated from functional tests.

Before benchmarking:

```text
1. Start from a known environment.
2. Record CPU/RAM.
3. Record Kafka configuration.
4. Record partition count.
5. Record processor configuration.
6. Record Redis configuration.
7. Start with a controlled workload.
```

Measure:

```text
events/sec
p50 latency
p95 latency
p99 latency
consumer lag
CPU
memory
error rate
DLQ rate
```

Never fabricate benchmark results.

---

# 18. Load-Test Progression

Use progressively larger workloads:

```text
1,000 events/sec
        ↓
10,000 events/sec
        ↓
50,000 events/sec
        ↓
100,000 events/sec
```

If the system fails at a lower rate, document the actual result.

Do not artificially tune the workload to produce a desired benchmark.

---

# 19. Logs

Logs should be:

- structured where practical
- timestamped
- useful for debugging
- configurable by log level

Avoid logging every high-frequency event at normal production log levels.

At high throughput, excessive logging can itself become a performance bottleneck.

Never log:

- secrets
- credentials
- authentication tokens
- unnecessary sensitive data

---

# 20. Metrics

Relevant services should expose metrics for:

```text
event throughput
processing latency
Kafka consumer lag
Kafka producer errors
WebSocket connections
WebSocket reconnects
duplicates
out-of-order events
validation failures
DLQ events
signal count
Redis latency
API latency
API errors
```

Metrics should be preferred over high-volume logs for continuous operational measurements.

---

# 21. Git Workflow

Keep commits focused.

Prefer commits such as:

```text
bootstrap project structure
add docker compose infrastructure
implement market event schema
implement market simulator
implement websocket gateway
add kafka processor
add redis materialization
add volatility detection
add dlq handling
add api endpoints
add frontend dashboard
add observability
add failure tests
add load tests
```

Avoid giant commits containing unrelated stages.

Do not rewrite existing history unless explicitly requested.

---

# 22. Dependency Management

Before adding a dependency:

1. Check whether the functionality already exists in the standard library.
2. Check whether an existing project dependency can provide it.
3. Determine whether the dependency is necessary.
4. Add it to the official dependency configuration.
5. Run tests.

Avoid dependency proliferation.

---

# 23. Documentation Updates

When implementation changes behavior, update the relevant documentation.

Examples:

```text
Architecture change
    → docs/architecture.md

Schema change
    → docs/event-schema.md

Architectural decision
    → docs/decisions.md

Implementation progress
    → docs/implementation-status.md

Performance result
    → docs/performance.md

Failure behavior
    → docs/failure-modes.md
```

Documentation should describe the actual implementation, not an aspirational design.

---

# 24. Stage Completion Checklist

Before marking any implementation stage `COMPLETE`:

```text
[ ] Requirements reviewed
[ ] Existing implementation inspected
[ ] Stage scope respected
[ ] Code implemented
[ ] Unit tests added
[ ] Unit tests pass
[ ] Integration tests added where applicable
[ ] Integration tests pass
[ ] Runtime behavior verified
[ ] Logs inspected
[ ] Relevant metrics verified
[ ] Documentation updated
[ ] Known limitations documented
[ ] implementation-status.md updated
```

---

# 25. Agent Stop Rule

The agent must stop when:

- the requested stage is complete
- required tests pass
- verification is complete
- documentation is updated

The agent must **not automatically continue to the next stage**.

The next stage requires an explicit instruction.

---

# 26. When Something Is Blocked

If a stage cannot be completed:

```text
Status: BLOCKED
```

Document:

```text
Blocker:
Why it occurs:
What was attempted:
Evidence:
What is needed:
```

Do not hide blockers by implementing an unrelated workaround.

---

# 27. Final Verification

Before declaring the entire project complete, perform:

```text
Clean environment startup
        ↓
End-to-end functional test
        ↓
Failure tests
        ↓
DLQ/replay test
        ↓
Observability verification
        ↓
Load test
        ↓
Performance analysis
        ↓
Documentation review
```

The final README must allow another developer to reproduce the project without relying on undocumented steps.