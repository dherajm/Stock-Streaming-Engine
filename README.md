# Fault-Tolerant Real-Time Market Data Streaming Platform

[![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org/downloads/)
[![Code Style: Ruff](https://img.shields.io/badge/code%20style-ruff-000000.svg)](https://github.com/astral-sh/ruff)
[![Type Checked: Mypy](https://img.shields.io/badge/type%20checked-mypy-blue.svg)](https://mypy.readthedocs.io/)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-green.svg)](LICENSE)

A low-latency distributed streaming platform. It ingests live market data over
WebSocket, publishes it durably to Kafka, processes it statefully in real time,
keeps a Redis materialized view, detects statistical volatility anomalies, and
serves results through a REST/WebSocket API and a React dashboard.

This is a distributed-systems project with a frontend. It demonstrates:

- partition-aware Kafka processing
- at-least-once semantics
- duplicate and out-of-order handling
- a dead-letter queue with replay
- observability
- failure recovery
- measured performance

**Measured on an Apple M3 Pro laptop** (single Kafka broker, details in
[docs/performance.md](docs/performance.md)):

| Scenario | Throughput | End-to-end latency (Kafka → processed) |
|---|---|---|
| 1 processor, 10k ev/s | 9.9k ev/s sustained, 0 lag | p50 5.0 ms · p95 9.5 ms · p99 10.0 ms |
| 1 processor, saturation | ~40k ev/s (CPU-bound) | queueing beyond this point |
| 3 processors, 50k ev/s | 49.4k ev/s sustained | p50 5.8 ms · p95 10.3 ms · p99 14.1 ms |
| Processor SIGKILL → restart | no event loss | caught up in 7–13 s |

---

## 1. Architecture

```text
Market Data Simulator ──WebSocket──► Feed Gateway ──► Kafka: market.ticks (key = symbol, 6 partitions)
                                          │                        │
                                          │ invalid                ▼
                                          ▼                 Stream Processor (consumer group)
                                    Kafka: market.dlq ◄──── │  validate → dedupe → order check
                                          │      invalid /  │  → rolling statistics → signals
                                          │      exhausted  │
                                          ▼                 ├──► Redis (materialized view)
                                    DLQ Replayer            └──► Kafka: market.signals
                                    (inspect / patch /                   │
                                     replay → market.ticks)              ▼
                                                    API (FastAPI: REST + /ws/market)
                                                          │   reads Redis, consumes signals
                                                          ▼
                                                 React dashboard (Vite)
```

Key principles (full list in [docs/decisions.md](docs/decisions.md)):

1. **Kafka is the durable backbone.** Redis is a disposable view that can be
   rebuilt by replaying `market.ticks`.
2. **Partition by symbol.** Ordering is per instrument, and different
   instruments are processed in parallel.
3. **At-least-once.** Offsets are committed manually, only after Redis writes
   and Kafka publishes are flushed. Duplicates are detected by `event_id`.
   Exactly-once is **not** claimed.
4. **Lightweight gateway.** Statistics live in the Stream Processor.
5. **Poison messages never block the stream.** They go to `market.dlq` and can
   be patched and replayed.
6. **Measured, not assumed.** Every performance number links to a reproducible
   run.

---

## 2. Repository layout

```text
.
├── simulator/                 # WebSocket market-data simulator (GBM prices, anomaly injection)
├── services/
│   ├── feed_gateway/          # WebSocket client → validate/normalize → Kafka (+ DLQ)
│   ├── stream_processor/      # Kafka consumer: state, statistics, signals, Redis, DLQ
│   ├── api/                   # FastAPI REST + WebSocket hub
│   └── dlq_replayer/          # CLI: list / inspect / patch / replay DLQ records
├── shared/                    # Event models, validation, Kafka + Redis helpers, metrics utils
├── frontend/                  # React + TypeScript + Recharts dashboard
├── infrastructure/            # Prometheus scrape configs, Grafana provisioning + dashboard
├── load-tests/                # Load-test harness and committed benchmark results
├── scripts/                   # Topic creation and live verification scripts
├── tests/
│   ├── unit/                  # 322 unit tests (no infrastructure needed)
│   └── integration/           # 30 tests against real Kafka + Redis
├── docs/                      # Architecture, ADRs, schemas, status, performance, failure modes
├── docker-compose.yml         # Kafka, Redis, Prometheus, Grafana (+ app services, profile "app")
├── Dockerfile                 # Python services image
└── Makefile
```

---

## 3. Quick start

### Prerequisites

- Python 3.12+ (with [`uv`](https://github.com/astral-sh/uv) recommended)
- Node.js 20+ and npm (dashboard)
- Kafka and Redis, either through **Docker Compose** or **installed natively**

```bash
cp .env.example .env
make install            # creates .venv and installs the package with dev extras
make frontend-install
```

### Option A — Docker Compose

```bash
make infra-up           # Kafka (KRaft) + topic init, Redis, Prometheus, Grafana
make infra-verify       # integration checks for the infrastructure
```

Then either run the services locally (Option C) or start everything in
containers:

```bash
make app-up             # docker compose --profile app up -d --build
# dashboard: http://localhost:8080   API: http://localhost:8000/docs
```

> The `app` profile images are defined but were not built during development
> because Docker was unavailable on the development machine. See
> [docs/implementation-status.md](docs/implementation-status.md).

### Option B — native infrastructure (no Docker)

This is the path all tests and benchmarks were run on (macOS, Homebrew):

```bash
brew install kafka redis prometheus grafana
brew services start redis
# Kafka 4.x runs in KRaft mode; format storage once, then start it:
KAFKA_CLUSTER_ID=$(kafka-storage random-uuid)
kafka-storage format --standalone -t "$KAFKA_CLUSTER_ID" -c /opt/homebrew/etc/kafka/server.properties
kafka-server-start /opt/homebrew/etc/kafka/server.properties
```

```bash
make topics             # market.ticks / market.signals / market.dlq, 6 partitions each
prometheus --config.file=infrastructure/prometheus/prometheus.local.yml
```

For Grafana, point its provisioning directory at `infrastructure/grafana/provisioning`. Set
`PROMETHEUS_URL=http://127.0.0.1:9090` and
`GRAFANA_DASHBOARDS_PATH=$PWD/infrastructure/grafana/dashboards`. See
[infrastructure/README.md](infrastructure/README.md).

### Option C — run the pipeline

In separate terminals:

```bash
make run-simulator      # ws://127.0.0.1:8765
make run-gateway        # metrics :8002
make run-processor      # metrics :8003
make run-api            # http://localhost:8000 (OpenAPI at /docs)
make frontend-dev       # http://localhost:5173
```

To exercise every path, inject anomalies into the simulator:

```bash
SIMULATOR_EVENTS_PER_SECOND=40 SIMULATOR_ANOMALY_RATE=0.01 SIMULATOR_DUPLICATE_RATE=0.01 \
SIMULATOR_OUT_OF_ORDER_RATE=0.01 SIMULATOR_INVALID_EVENT_RATE=0.005 make run-simulator
```

| UI | URL |
|---|---|
| Dashboard (dev) | http://localhost:5173 |
| API docs | http://localhost:8000/docs |
| Prometheus | http://localhost:9090 |
| Grafana (dashboard "Market Streaming Platform") | http://localhost:3000 |

---

## 4. Event flow and data

### Kafka topics

| Topic | Partitions | Key | Content |
|---|---:|---|---|
| `market.ticks` | 6 | `symbol` | canonical `MarketEvent` (schema v1) |
| `market.signals` | 6 | `symbol` | `SignalEvent` (`VOLATILITY_SPIKE`) |
| `market.dlq` | 6 | `symbol` or event id | `DLQEvent` with original payload, error, origin, retry count |

Schemas: [docs/event-schema.md](docs/event-schema.md).

### Redis materialized view

| Key | Type | Content |
|---|---|---|
| `market:{symbol}` | Hash | latest `price`, `quantity`, `change_pct`, `event_time`, `updated_at` |
| `metrics:{symbol}` | Hash | `log_return`, `rolling_mean`, `volatility`, `z_score`, `rolling_volume`, `observations`, `window_size`, `updated_at` |
| `signal:{symbol}` | String | latest signal JSON |
| `signals:recent` | List | last 100 signals, newest first |

### Statistical model (ADR-018)

```text
r_t     = ln(P_t / P_{t-1})
mean, σ = mean and sample std (ddof=1) of the previous N returns (excluding r_t)
z       = (r_t − mean) / σ
signal  if |z| ≥ threshold
```

| Parameter | Default | Variable |
|---|---|---|
| Window N | 100 | `PROCESSOR_STAT_WINDOW_SIZE` |
| Warm-up (min observations) | 30 | `PROCESSOR_STAT_MIN_OBSERVATIONS` |
| Threshold | 3.0 | `PROCESSOR_VOLATILITY_THRESHOLD` |

During warm-up, or when σ = 0, the z-score is `null` and no signal is
emitted.

---

## 5. API

| Method | Path | Description |
|---|---|---|
| GET | `/health` | liveness |
| GET | `/ready` | readiness: Redis reachable, signals consumer connected (503 otherwise) |
| GET | `/api/v1/market` | latest snapshot for all symbols |
| GET | `/api/v1/market/{symbol}` | snapshot (422 invalid symbol, 404 unknown) |
| GET | `/api/v1/market/{symbol}/metrics` | rolling statistics |
| GET | `/api/v1/market/{symbol}/signal` | latest signal |
| GET | `/api/v1/signals?limit=20` | recent signals (1–100) |
| GET | `/api/v1/system` | dependency status, WebSocket clients, symbols |
| GET | `/metrics` | Prometheus |
| WS | `/ws/market` | live market updates and signals |

If Redis is unavailable, state endpoints return `503 {"code": "STATE_UNAVAILABLE"}`.

### WebSocket protocol

```jsonc
// server → client on connect
{"type": "welcome", "symbols": ["AAPL", "AMD", ...]}
// client → server
{"action": "subscribe", "symbols": ["AAPL", "NVDA"]}
{"action": "unsubscribe", "symbols": ["NVDA"]}
{"action": "ping"}
// server → client
{"type": "subscribed", "symbols": ["AAPL"]}            // followed by a snapshot per symbol
{"type": "market_update", "symbol": "AAPL", "price": 228.42, "change_pct": 0.12,
 "volatility": 0.0011, "z_score": 0.4, "event_time": "...", "updated_at": "...", ...}
{"type": "signal", "symbol": "AAPL", "signal_type": "VOLATILITY_SPIKE", "z_score": 4.2, ...}
{"type": "error", "code": "INVALID_SUBSCRIPTION", "message": "Unknown symbol: XYZ"}
{"type": "pong"}
```

Error codes:

- `INVALID_JSON`
- `INVALID_MESSAGE`
- `UNKNOWN_ACTION`
- `INVALID_SUBSCRIPTION`
- `SUBSCRIPTION_LIMIT`
- `MESSAGE_TOO_LARGE`
- `STATE_UNAVAILABLE`

The server disconnects clients that cannot keep up.

---

## 6. Dead-letter queue

```bash
python -m services.dlq_replayer list [--error-type VALIDATION_ERROR] [--limit 20] [--json]
python -m services.dlq_replayer inspect --event-id <id>
python -m services.dlq_replayer replay  --event-id <id> --patch '{"price": "101.25"}' --dry-run
python -m services.dlq_replayer replay  --event-id <id> --patch '{"price": "101.25"}'
```

Replays are re-validated and sent to `market.ticks` with `key = symbol`. Retry
policy and origins are described in ADR-020.

---

## 7. Failure behaviour

| Failure | Behaviour |
|---|---|
| Feed disconnect | gateway reconnects with backoff + jitter and resubscribes |
| Malformed / invalid event | routed to `market.dlq`; the stream continues |
| Transient processing error | retried 3× with backoff, then DLQ |
| Processor crash | uncommitted events re-delivered on restart (verified: no loss) |
| Duplicate / out-of-order | detected, counted, state not corrupted |
| Redis outage | processing and commits continue; API returns 503; view self-heals |
| Burst | Kafka absorbs it; lag is visible and drains |

The full matrix, the verification for each row, and known limitations are in
[docs/failure-modes.md](docs/failure-modes.md).

---

## 8. Observability

| Component | Metrics endpoint |
|---|---|
| Feed Gateway | `:8002/metrics` |
| Stream Processor | `:8003/metrics` |
| API | `:8000/metrics` |

Highlights:

- `pipeline_ingest_to_processed_seconds` (end-to-end latency histogram)
- `processor_consumer_lag{partition}`
- `processor_redis_write_seconds`
- duplicates, out-of-order, DLQ and signal counters
- `gateway_reconnects_total`
- `api_ws_clients`

Grafana provisions the **Market Streaming Platform** dashboard
(`infrastructure/grafana/dashboards/market-streaming.json`) automatically.

---

## 9. Testing and benchmarks

```bash
make check              # ruff format check, ruff lint, mypy --strict, unit tests
make test-integration   # needs Kafka + Redis (Docker or native)
make frontend-test      # vitest
make frontend-build     # tsc + vite build
make load-test RATES=1000,10000 DURATION=30 PROCESSORS=1 LABEL=mine
```

Benchmark method, raw numbers, the bottleneck analysis and the batched-writes
optimization (≈7× throughput, ADR-021) are documented in
[docs/performance.md](docs/performance.md). Raw results are in
[load-tests/results/](load-tests/results/).

---

## 10. Configuration

All behaviour is configured with environment variables. Each service has its
own prefix:

- `SIMULATOR_*`
- `GATEWAY_*`
- `PROCESSOR_*`
- `API_*`

The processor and API also fall back to the shared `KAFKA_BOOTSTRAP_SERVERS`
and `REDIS_URL`. See [.env.example](.env.example) for every variable and its
default.

---

## 11. Limitations and future work

Limitations:

- Single-broker, RF=1 local Kafka and a non-persistent Redis. This is not a
  production durability configuration.
- Rolling statistics are kept in memory and are not checkpointed.
- The gateway has no spill buffer for long Kafka outages.
- Benchmarks come from one laptop shared by producers, broker and consumers.
- The Docker `app` profile is defined but has not been verified.

Possible next steps:

- Real market-data provider as a second gateway input.
- Statistics checkpointing to a compacted Kafka topic.
- Multi-broker cluster benchmarks.
- Volume-anomaly signals.

---

## Documentation

| Document | Contents |
|---|---|
| [docs/architecture.md](docs/architecture.md) | system architecture |
| [docs/requirements.md](docs/requirements.md) | functional and non-functional requirements |
| [docs/event-schema.md](docs/event-schema.md) | event contracts |
| [docs/decisions.md](docs/decisions.md) | architecture decision records (ADR-001 – ADR-021) |
| [docs/implementation-plan.md](docs/implementation-plan.md) | staged plan |
| [docs/implementation-status.md](docs/implementation-status.md) | stage status and verification |
| [docs/performance.md](docs/performance.md) | benchmarks |
| [docs/failure-modes.md](docs/failure-modes.md) | failure behaviour |
| [docs/development-workflow.md](docs/development-workflow.md) | development workflow |

## License

[Apache License 2.0](LICENSE)
