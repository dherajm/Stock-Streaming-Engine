# Implementation Status

## Fault-Tolerant Real-Time Market Data Streaming Platform

**Last Updated:** 2026-12-19

---

# Current Status

**Overall Status:** COMPLETE (local, native infrastructure)

**Current Stage:** All stages 0–18 complete. Docker Compose application services are defined but not yet verified (see Known Technical Debt).

---

# Stage Status

| Stage | Component | Status |
|---:|---|---|
| 0 | Project Bootstrap | COMPLETE |
| 1 | Infrastructure | COMPLETE |
| 2 | Event Contracts | COMPLETE |
| 3 | Market Simulator | COMPLETE |
| 4 | Feed Gateway | COMPLETE |
| 5 | Stream Processor | COMPLETE |
| 6 | Redis | COMPLETE |
| 7 | Statistical Engine | COMPLETE |
| 8 | Signal Generation | COMPLETE |
| 9 | Dead Letter Queue | COMPLETE |
| 10 | DLQ Replay | COMPLETE |
| 11 | REST API | COMPLETE |
| 12 | API WebSocket | COMPLETE |
| 13 | Frontend | COMPLETE |
| 14 | Observability | COMPLETE |
| 15 | Failure Testing | COMPLETE |
| 16 | Load Testing | COMPLETE |
| 17 | Performance Optimization | COMPLETE |
| 18 | Final Documentation | COMPLETE |

---

# Rules for Updating This File

The implementation agent must update this document whenever a stage changes state.

Allowed states:

```text
NOT STARTED
IN PROGRESS
BLOCKED
PARTIAL
COMPLETE
```

A stage may only be marked `COMPLETE` when:

- implementation is present
- automated tests pass
- required integration verification passes
- known limitations are documented

---

## Stage 0 — Project Bootstrap

Status: COMPLETE

Implemented:
- Standard repository directory hierarchy (`services/`, `shared/`, `infrastructure/`, `frontend/`, `simulator/`, `load-tests/`, `docs/`, `tests/`)
- Subservice packages under `services/` (`feed_gateway/`, `stream_processor/`, `api/`, `dlq_replayer/`)
- Base project configuration files: `pyproject.toml`, `requirements.txt`, `requirements-dev.txt`, `.gitignore`, `.env.example`, `Makefile`, and `README.md`
- Documentation hierarchy with canonical markdown files moved into `docs/` (`architecture.md`, `decisions.md`, `event-schema.md`, `implementation-plan.md`, `implementation-status.md`, `requirements.md`)
- Python 3.12 virtual environment (`.venv`) using `uv`
- Testing configured with pytest, pytest-asyncio, and pytest-cov
- Code formatting and linting configured with Ruff
- Static type checking configured with Mypy in strict mode
- Automated smoke/bootstrap test suite in `tests/unit/test_bootstrap.py`

Tests:
- `tests/unit/test_bootstrap.py::test_python_version` (PASSED)
- `tests/unit/test_bootstrap.py::test_application_packages_importable` (7 packages, all PASSED)
- `tests/unit/test_bootstrap.py::test_third_party_dependencies` (PASSED)
- `tests/unit/test_bootstrap.py::test_repository_structure` (PASSED)
- `tests/unit/test_bootstrap.py::test_documentation_files_exist` (PASSED)

Verification:
- `make install`: virtual environment created using Python 3.12.13 and dependencies installed in editable mode
- `make format-check`: all files formatted per Ruff standards
- `make lint`: Ruff static analysis passed with 0 errors
- `make typecheck`: Mypy strict type checking passed across 12 source files
- `make test`: all 11 tests passed in 0.04s
- `make test-cov`: 100% test coverage on initial packages
- `make check`: composite target executed `format-check`, `lint`, `typecheck`, and `test` cleanly

Known limitations:
- Application business logic (Kafka, Redis, WebSocket gateway, stream processor, simulator, API, frontend) is not yet implemented (deferred to future stages per plan).

Files changed:
- `.gitignore` (created)
- `.env.example` (created)
- `pyproject.toml` (created)
- `requirements.txt` (created)
- `requirements-dev.txt` (created)
- `Makefile` (created)
- `README.md` (created)
- `shared/__init__.py` (created)
- `simulator/__init__.py` (created)
- `services/__init__.py` (created)
- `services/feed_gateway/__init__.py` (created)
- `services/stream_processor/__init__.py` (created)
- `services/api/__init__.py` (created)
- `services/dlq_replayer/__init__.py` (created)
- `infrastructure/README.md` (created)
- `frontend/README.md` (created)
- `load-tests/README.md` (created)
- `tests/__init__.py` (created)
- `tests/conftest.py` (created)
- `tests/unit/__init__.py` (created)
- `tests/unit/test_bootstrap.py` (created)
- `tests/integration/__init__.py` (created)
- `docs/architecture.md` (moved from root)
- `docs/decisions.md` (moved from root)
- `docs/event-schema.md` (moved from root)
- `docs/implementation-plan.md` (moved from root)
- `docs/implementation-status.md` (moved from root and updated)
- `docs/requirements.md` (moved from root)

---

## Stage 1 — Infrastructure

Status: COMPLETE

Implemented:
- Docker Compose configuration (`docker-compose.yml`) for local multi-service infrastructure
- Apache Kafka 3.8.0 in KRaft mode (`market-kafka`) with dual listeners: internal (`29092`) for container network and host (`9092`) for local applications
- Topic initialization service (`market-kafka-init`) automating topic creation on startup
- Provisioned three authoritative Kafka topics with 6 configurable partitions:
  - `market.ticks`
  - `market.signals`
  - `market.dlq`
- Redis 7.4-alpine (`market-redis`) for in-memory materialized view storage
- Prometheus v2.54.0 (`market-prometheus`) configured for scraping system metrics
- Grafana 11.1.0 (`market-grafana`) provisioned with Prometheus datasource and dashboard directories
- Health checks configured on all running containers
- Persistent volumes configured for Kafka, Redis, Prometheus, and Grafana
- Makefile automation targets (`make infra-up`, `make infra-down`, `make infra-status`, `make infra-logs`, `make infra-clean`, `make infra-verify`)
- Integration test suite in `tests/integration/test_infrastructure.py`

Tests:
- `tests/integration/test_infrastructure.py::test_kafka_port_reachable` (PASSED)
- `tests/integration/test_infrastructure.py::test_kafka_topics_exist` (PASSED: verified market.ticks, market.signals, market.dlq each have 6 partitions)
- `tests/integration/test_infrastructure.py::test_redis_reachable` (PASSED: verified Redis RESP PING/PONG response)
- `tests/integration/test_infrastructure.py::test_prometheus_healthy` (PASSED: verified 200 OK on /-/healthy)
- `tests/integration/test_infrastructure.py::test_grafana_healthy` (PASSED: verified 200 OK and database status "ok" on /api/health)

Verification:
- All 4 long-running services (`market-kafka`, `market-redis`, `market-prometheus`, `market-grafana`) are healthy in `docker compose ps`
- Kafka key preservation and messaging verified via test producer/consumer on `market.ticks` with key `AAPL`
- Redis read/write verified via `SET` and `GET`
- Prometheus self-scraping verified active
- Grafana proxy connection to Prometheus verified via `/api/datasources/proxy/...`
- Full test suite passed (16 tests total: 11 unit, 5 integration)

Known limitations:
- Downstream market services (simulator, gateway, stream processor, API, frontend) are not yet implemented or running; Prometheus currently lists them as down targets until implemented.

Files changed:
- `docker-compose.yml` (created)
- `infrastructure/README.md` (updated)
- `infrastructure/prometheus/prometheus.yml` (created)
- `infrastructure/grafana/provisioning/datasources/prometheus.yml` (created)
- `infrastructure/grafana/provisioning/dashboards/dashboards.yml` (created)
- `Makefile` (updated with infra targets)
- `tests/integration/test_infrastructure.py` (created)
- `docs/development-workflow.md` (renamed)
- `docs/implementation-status.md` (updated)

---

## Stage 2 — Event Contracts

Status: COMPLETE

Implemented:
- `shared/models.py` — canonical Pydantic v2 models implementing the authoritative schemas from `docs/event-schema.md`:
  - `MarketEvent` (§7–§13): the primary event flowing through Feed Gateway → Kafka `market.ticks` → Stream Processor
  - `SignalEvent` (§14–§19): derived signal event published to `market.signals`
  - `DLQEvent` (§20–§24): dead-letter queue event wrapping permanently failed processing attempts
- `EventType` enum (`TRADE`) per §10.5
- `SignalType` enum (`VOLATILITY_SPIKE`) per §17
- `DLQErrorType` enum with all 7 categories per §23
- UTC timestamp enforcement on all datetime fields (`_require_utc`, rejects naive datetimes)
- ISO 8601 with trailing `Z` serialization (`_serialize_dt`) per §6
- `Decimal` for price and quantity fields, serialized as strings to preserve exactness per §11
- Schema version validation — only version 1 accepted, unsupported versions rejected
- Kafka helper methods on each model: `kafka_key()`, `to_kafka_payload()`, `from_kafka_payload()`
- `shared/__init__.py` exports all public symbols

Design decisions:
- `price` and `quantity` use `Decimal` internally, serialized as strings on the wire (§11)
- `SignalEvent.log_return` uses Python name `log_return` with alias `return` for the wire format (§16); `to_kafka_payload()` uses `by_alias=True`
- Enums use `StrEnum` (Python 3.11+) per pyupgrade/ruff standards
- `DLQEvent.original_payload` accepts `dict[str, Any] | str` to handle both parsed and unparseable payloads

Tests:
- `tests/unit/test_models.py` — 103 tests covering §41 of `docs/event-schema.md`:
  - Valid MarketEvent construction and field access
  - Invalid MarketEvent (zero/negative price & quantity, blank fields, naive timestamps, bad schema version, unsupported event type, missing required fields)
  - Valid SignalEvent construction
  - Invalid SignalEvent
  - Valid DLQEvent construction
  - Invalid DLQEvent
  - Serialization/deserialization round-trips for all three event types
  - UTC enforcement and ISO 8601 `Z`-suffix serialization
  - Kafka key method behaviour
  - Enum completeness
  - Package import verification

Verification:
- `make format-check`: passed (27 files formatted correctly)
- `make lint`: Ruff passed with 0 errors across all source files
- `make typecheck`: Mypy strict mode passed across 15 source files
- `make test`: 103 tests passed in 0.16s
- `make check`: all targets (format-check, lint, typecheck, test) passed cleanly

Known limitations:
- Schema version is validated against `SUPPORTED_SCHEMA_VERSIONS = {1}`; adding new versions requires updating this constant and the tests.
- No Kafka/Redis integration tests for the event models yet; serialization is verified through unit round-trips. Producer/consumer integration tests will be added when the Feed Gateway and Stream Processor are implemented.

Files changed:
- `shared/models.py` (created)
- `shared/__init__.py` (updated)
- `tests/unit/test_models.py` (created)
- `docs/implementation-status.md` (updated)

---

## Stage 3 — Market Simulator

Status: COMPLETE

Implemented:
- `simulator/config.py`:
  - `SimulatorConfig` using Pydantic Settings with `SIMULATOR_` environment variable prefix support
  - Configurable symbols (default: AAPL, MSFT, NVDA, GOOG, AMZN, TSLA, META, AMD)
  - Configurable event rates (`events_per_second`, `burst_probability`, `burst_size`)
  - Configurable simulation parameters (drift, volatility, min/max trade quantities)
  - Configurable anomaly injection rates: `volatility_spike_rate`, `volume_spike_rate`, `duplicate_rate`, `out_of_order_rate`, `invalid_event_rate`
  - Deterministic testing support via `random_seed`
  - WebSocket server host, port (default: 8765), heartbeat interval, log level
- `simulator/engine.py`:
  - `SimulatorEngine` producing realistic synthetic market data using Geometric Brownian Motion (GBM)
  - Multi-symbol price tracking with stateful price progression
  - Monotonically increasing sequence numbers per symbol
  - Anomaly simulation mechanisms:
    - Volatility spikes (sudden price jump with magnitude multiplier)
    - Volume spikes (quantity scaled up by configurable factor)
    - Duplicate event injection (replaying previous events with identical sequence and ID)
    - Out-of-order event delivery (buffering and emitting older sequence numbers)
    - Malformed payload generation (corrupted JSON, negative values, missing required fields, invalid timestamps)
  - `current_price` and `current_sequence` inspection helpers
- `simulator/server.py`:
  - `SimulatorServer` using `websockets.asyncio.server`
  - Per-connection symbol subscription management (filtering ticks by symbol upon receiving `{"action": "subscribe", "symbols": [...]}`)
  - Broadcast loop delivering ticks to all connected clients at the configured event rate
  - Graceful connection cleanup on client disconnect without affecting server stability
  - Clean shutdown lifecycle using `asyncio.Event`
- `simulator/__main__.py`:
  - Executable entry point (`python -m simulator`) with structured logging and signal handling
- `simulator/__init__.py`:
  - Public exports (`SimulatorConfig`, `SimulatorEngine`, `SimulatorServer`, `run`)

Tests:
- `tests/unit/test_simulator_engine.py` (50 unit tests):
  - Configuration parsing, defaults, env var overrides, validation
  - Price generation: GBM math, non-negativity, deterministic seed reproducibility
  - Sequence generation: monotonic sequence numbers per symbol, independent per-symbol state
  - Anomaly generation: volatility spikes, volume spikes, duplicate injection, out-of-order sequence injection, malformed event emission
  - Model compatibility: generated events pass `MarketEvent` canonical validation
- `tests/integration/test_simulator_ws.py` (9 integration tests):
  - WebSocket server startup and connection acceptance
  - Live client receives valid `MarketEvent` deserialized payloads
  - Multi-event streaming and throughput
  - Multi-symbol emission
  - Client disconnection resilience
  - Multiple concurrent client connections
  - Source field verification
  - Dynamic client symbol subscription filtering
  - Strict canonical schema compliance across all received messages

Verification:
- `make format-check`: passed (33 files formatted correctly)
- `make lint`: Ruff passed with 0 errors
- `make typecheck`: Mypy passed across 16 source files
- `pytest`: 169 tests passed in 2.92s

Files changed:
- `simulator/__init__.py` (updated)
- `simulator/config.py` (created)
- `simulator/engine.py` (created)
- `simulator/server.py` (created)
- `simulator/__main__.py` (created)
- `tests/unit/test_simulator_engine.py` (created)
- `tests/integration/test_simulator_ws.py` (created)
- `Makefile` (updated with `run-simulator`)
- `docs/implementation-status.md` (updated)

---

## Stage 4 — Feed Gateway

Status: COMPLETE

Implemented:
- `services/feed_gateway/config.py`:
  - `GatewayConfig` backed by Pydantic Settings with `GATEWAY_` environment variable prefix support
  - Upstream WebSocket URL (`ws_url`, default: `ws://127.0.0.1:8765`)
  - Kafka bootstrap servers (`kafka_bootstrap_servers`, default: `localhost:9092`)
  - Target Kafka topic (`kafka_topic`, default: `market.ticks`)
  - Subscribed symbols list (comma-separated string or list)
  - Reconnect parameters: `reconnect_initial_delay` (0.5s), `reconnect_max_delay` (30.0s), `reconnect_backoff_factor` (2.0), `reconnect_jitter` (0.1)
  - Heartbeat settings: `ping_interval` (20.0s), `ping_timeout` (10.0s)
  - Producer configuration: `client_id`, `producer_acks` ("1")
  - Logging level (`log_level`)
- `services/feed_gateway/normalizer.py`:
  - `normalize_and_validate`:
    - Assigns `ingest_time = datetime.now(UTC)` per §5.2
    - Preserves existing `event_id` or generates a fresh UUIDv4 per §4
    - Normalizes symbol to uppercase and strips whitespace
    - Validates payload against canonical `MarketEvent` contract
    - Returns `(MarketEvent, None)` on success
    - Returns `(None, ValidationFailure)` on error, classifying failure into `DLQErrorType` (`INVALID_PRICE`, `INVALID_QUANTITY`, `MISSING_REQUIRED_FIELD`, `INVALID_TIMESTAMP`, `UNSUPPORTED_EVENT_TYPE`, `SCHEMA_VALIDATION`) without raising unhandled exceptions
  - `ValidationFailure`: Dataclass capturing raw payload, error type, message, and timestamp for future Stage 9 DLQ integration
- `services/feed_gateway/producer.py`:
  - `GatewayKafkaProducer`:
    - Wraps `aiokafka.AIOKafkaProducer`
    - Message key = `event.symbol.encode("utf-8")` (ensuring Kafka partition ordering per ADR-003)
    - Message value = `event.to_kafka_payload()` (canonical serialized JSON bytes)
    - Non-blocking asynchronous buffer appending (`await producer.send()`) with delivery failure callbacks
    - Synchronous wait helper (`send_and_wait()`) for verification tests
    - Graceful startup and flush/shutdown (`start()`, `stop()`)
- `services/feed_gateway/gateway.py`:
  - `FeedGateway`:
    - Full connection lifecycle management (`DISCONNECTED`, `CONNECTING`, `CONNECTED`, `STOPPING`)
    - Bounded exponential backoff with random jitter on disconnect
    - Automatic symbol resubscription upon connection/reconnection
    - WebSocket receive loop dispatching to normalizer and producer
    - Drops invalid messages without publishing to Kafka, recording validation error telemetry and triggering `on_validation_failure` hook
    - Graceful shutdown (`stop()`) cleanly closing WebSocket client and flushing Kafka producer
    - Telemetry tracking: `messages_received`, `events_published`, `validation_errors`, `reconnect_count`, `connection_state`
- `services/feed_gateway/__main__.py`:
  - CLI entry point runnable via `python -m services.feed_gateway` or `make run-gateway`
  - Structured logging and signal handling (`SIGINT`, `SIGTERM`)
- `services/feed_gateway/__init__.py`:
  - Public exports: `FeedGateway`, `GatewayConfig`, `GatewayKafkaProducer`, `normalize_and_validate`, `ValidationFailure`, `ConnectionState`, `GatewayMetrics`, `get_config`
- `pyproject.toml`:
  - Added `aiokafka>=0.11.0,<1.0.0` dependency and mypy override

Tests:
- `tests/unit/test_feed_gateway.py` (27 unit tests):
  - `GatewayConfig` defaults, comma-separated and list symbol parsing, env var overrides, max delay validation
  - Normalization: JSON string, bytes, dict, ingest_time generation, UUID4 generation if absent, uppercase symbols
  - Validation failure categorization: malformed JSON, non-object JSON, negative price, zero price, negative quantity, missing required fields, unsupported event type, naive timestamps, invalid timestamps
  - Exponential backoff calculation: exponential growth, ceiling cap at max_delay, jitter bounds
  - Gateway message processing: valid payload publishing, invalid message dropping and hook invocation, lifecycle state updates
- `tests/integration/test_feed_gateway_e2e.py` (4 e2e integration tests against real Kafka and Simulator):
  - End-to-end event streaming: Market Simulator -> WebSocket -> Feed Gateway -> Kafka (`market.ticks`) -> Consumer; verified key=symbol, valid `MarketEvent` schema, price/quantity > 0, ingest_time populated
  - Simulator stop and restart recovery: verified gateway detects disconnect, enters backoff, reconnects automatically when simulator restarts, and resumes event stream to Kafka
  - Symbol subscription filtering: verified gateway sends subscription request and restricts Kafka stream to requested symbols
  - Invalid event rejection: simulator running with 50% invalid rate; verified invalid events are dropped by gateway and never reach Kafka `market.ticks`, while valid events continue flowing

Verification:
- `make check`: passed (40 files formatted, Ruff linter clean, Mypy strict mode clean across 28 source files, 182 unit tests passed in 0.22s)
- Full test suite: 200 passed in 11.92s
- Live runtime execution verified against Docker Kafka broker (`localhost:9092`)

Files changed:
- `pyproject.toml` (updated with `aiokafka` and mypy override)
- `Makefile` (updated with `run-gateway`)
- `services/feed_gateway/config.py` (created)
- `services/feed_gateway/normalizer.py` (created)
- `services/feed_gateway/producer.py` (created)
- `services/feed_gateway/gateway.py` (created)
- `services/feed_gateway/__main__.py` (created)
- `services/feed_gateway/__init__.py` (updated)
- `tests/unit/test_feed_gateway.py` (created)
- `tests/integration/test_feed_gateway_e2e.py` (created)
- `docs/implementation-status.md` (updated)

---

## Stage 5 — Stream Processor

Status: COMPLETE

Implemented:
- `services/stream_processor/config.py`:
  - `ProcessorConfig` via `pydantic-settings` with `PROCESSOR_` env prefix
  - Configurable `kafka_bootstrap_servers` (default: `localhost:9092`), `kafka_topic` (default: `market.ticks`), `consumer_group` (default: `market-processor`)
  - Configurable `auto_offset_reset` (`earliest` or `latest`), `enable_auto_commit=False` for explicit at-least-once commits
  - Configurable `commit_interval_records` (default: 100) and `commit_interval_seconds` (default: 2.0s)
  - Configurable `duplicate_history_size` (default: 10,000 per symbol)
- `services/stream_processor/state.py`:
  - `BoundedIdSet`: Bounded ordered set implementing FIFO/LRU eviction of old event IDs once capacity is reached to prevent unbounded memory growth while retaining duplicate detection capability (ADR-016)
  - `SymbolState`: In-memory state tracking for each instrument:
    - `last_price`, `previous_price`, `last_quantity`, `last_event_time`, `last_provider_sequence`, `last_event_id`
    - Telemetry counters: `events_processed`, `duplicates_detected`, `out_of_order_detected`
    - Per-symbol `recent_event_ids` instance (`BoundedIdSet`)
  - `StateStore`: Enforces deterministic state transition semantics:
    - Normal sequence / new event: advances `last_price`, `previous_price`, `last_provider_sequence`, `last_event_time`
    - Duplicate event (matched `event_id` or identical `provider_sequence` with identical `event_id`): increments `duplicates_detected`, preserves existing state without advance
    - Out-of-order event (strictly lower `provider_sequence`): increments `out_of_order_detected`, records telemetry, preserves latest state without corruption
  - `ProcessingStatus` enum: `PROCESSED`, `DUPLICATE`, `OUT_OF_ORDER`, `DESERIALIZATION_ERROR`, `PROCESSING_ERROR`
  - `ProcessingResult`: Immutable dataclass capturing event, status, symbol, error message, and timestamp
- `services/stream_processor/processor.py`:
  - `StreamProcessor`:
    - Asynchronous consumer using `AIOKafkaConsumer` subscribing to `market.ticks` in consumer group `market-processor`
    - Consumer rebalance and partition assignment tracking (`on_partitions_assigned`, `on_partitions_revoked`), exposing active partitions in `ProcessorMetrics`
    - At-least-once manual offset commit strategy committing periodically or after batch thresholds
    - Error boundary: deserialization and validation errors are recorded without halting the consumer loop, preparing for DLQ routing in Stage 9
    - Graceful shutdown (`stop()`) committing final offsets and leaving the consumer group cleanly
    - Event callback hook (`on_result`) for future downstream pipelines (Redis materialization, statistical engine)
- `services/stream_processor/__main__.py`:
  - CLI entry point runnable via `python -m services.stream_processor` or `make run-processor`
  - Signal handlers (`SIGINT`, `SIGTERM`) for graceful termination
- `services/stream_processor/__init__.py`:
  - Public exports: `StreamProcessor`, `ProcessorConfig`, `ProcessorMetrics`, `StateStore`, `SymbolState`, `BoundedIdSet`, `ProcessingResult`, `ProcessingStatus`, `get_config`
- `Makefile`:
  - Added `run-processor` target
- `docs/decisions.md`:
  - Documented `ADR-016: Stream Processor State, Duplicate Detection, and Offset Commit Strategy`

Tests:
- `tests/unit/test_stream_processor.py` (19 unit tests):
  - Configuration defaults, validation, and env overrides
  - `BoundedIdSet` capacity bounds, FIFO eviction, duplicate return semantics
  - State store initial and subsequent transitions, independent per-symbol state
  - Duplicate detection by `event_id` preserving state and recording telemetry
  - Out-of-order detection by sequence number preserving latest state and recording telemetry
  - Raw Kafka record parsing, deserialization failure handling, exception boundaries
- `tests/integration/test_stream_processor_e2e.py` (4 e2e integration tests against real Kafka):
  - Multi-symbol state updates: 10 events per symbol across 3 symbols; verified partition-aware consumption, price progression, and independent symbol state
  - Duplicate event rejection: repeated event ID rejected as duplicate without advancing latest price
  - Out-of-order event handling: events arriving with lower sequence numbers detected without state corruption, subsequent higher sequence advances normally
  - Consumer group offset resumption: stopping processor, producing new events, and resuming with same consumer group resumes from committed offset without re-consuming old events

Verification:
- `make check`: passed (ruff format, ruff lint, mypy strict mode clean across 34 source files, 223 total automated tests passed in 16.75s)
- Live end-to-end pipeline verification (`scripts/verify_stream_processor_live.py`):
  - Ran Market Simulator (WS) -> Feed Gateway -> Kafka (`market.ticks`) -> Stream Processor (`market-processor`)
  - Verified consumer group partition assignments: assigned all 6 partitions `[0, 1, 2, 3, 4, 5]`
  - Verified consumer group describe: offsets committed and advancing with low lag
  - Verified 297 consumed events, 260 processed, 16 duplicates detected, 21 out-of-order detected, 0 errors
  - Verified per-symbol state snapshot accurately tracked AAPL, MSFT, NVDA, GOOG, AMZN, TSLA, META, AMD
  - Clean graceful shutdown verified across all components

Files changed:
- `services/stream_processor/config.py` (created)
- `services/stream_processor/state.py` (created)
- `services/stream_processor/processor.py` (created)
- `services/stream_processor/__main__.py` (created)
- `services/stream_processor/__init__.py` (created)
- `tests/unit/test_stream_processor.py` (created)
- `tests/integration/test_stream_processor_e2e.py` (created)
- `scripts/verify_stream_processor_live.py` (created)
- `Makefile` (updated with `run-processor`)
- `docs/decisions.md` (updated with ADR-016)
- `docs/implementation-status.md` (updated)

---

## Verification environment for Stages 6–18

Docker was not available on the development machine, so Stages 6–18 were
verified against **natively installed** infrastructure (Homebrew): Kafka 4.4.0
(single broker, KRaft, topics `market.ticks`, `market.signals`, `market.dlq`
with 6 partitions), Redis 8.12.2, Prometheus and Grafana 13.4 provisioned from
`infrastructure/`. Python 3.12.13 on an Apple M3 Pro (macOS). See README
"Running without Docker".

---

## Stage 6 — Redis Materialization

Status: COMPLETE

Implemented:
- `shared/repository.py`: `RedisStateRepository` (alias `RedisMarketStateRepository`) — market/metrics hashes, latest-signal strings, capped `signals:recent` list, `list_symbols` via SCAN, `write_batch` (single pipeline), connection with timeouts. `services/stream_processor/repository.py` re-exports it.
- `shared/models.py`: `MetricsState` with `to_redis_dict` / `from_redis_dict`; `MarketState.from_redis_dict` accepts any mapping.
- Redis failures are logged and counted; the processor never stops consuming (ADR-017).

Tests: `tests/unit/test_redis_repository.py` (24), `tests/integration/test_pipeline_e2e.py`, `tests/integration/test_failure_modes.py::test_redis_outage_is_observable_and_recovers`.

## Stage 7 — Statistical Engine

Status: COMPLETE

Implemented: `services/stream_processor/statistics.py` — log returns, trailing-window mean / sample std, z-score, rolling volume, warm-up and zero-variance handling, atomic window updates; per-symbol `StatisticsEngine` (ADR-018). Parameters `PROCESSOR_STAT_WINDOW_SIZE`, `PROCESSOR_STAT_MIN_OBSERVATIONS`.

Tests: `tests/unit/test_statistics.py` (22, hand-computed fixtures).

## Stage 8 — Signal Generation

Status: COMPLETE

Implemented: `services/stream_processor/signals.py` (`SignalGenerator`, `volatility-v1`, `|z| ≥ PROCESSOR_VOLATILITY_THRESHOLD`); signals published to `market.signals` with key = symbol via `shared/kafka.py::KafkaPublisher` and materialized to `signal:{symbol}` / `signals:recent` (ADR-019).

Tests: `tests/unit/test_signals_and_dlq.py`, `tests/integration/test_pipeline_e2e.py` (spike → signal on Kafka and in Redis).

## Stage 9 — Dead Letter Queue

Status: COMPLETE

Implemented: `shared/validation.py` (shared decode + error categorization); processor routes malformed/invalid records and exhausted retries to `market.dlq`; DLQ publish failure surfaces without committing; Feed Gateway routes invalid WebSocket messages to the DLQ with origin `feed.websocket` (ADR-020).

Tests: `tests/unit/test_signals_and_dlq.py` (25 total in file), `tests/unit/test_feed_gateway.py::TestGatewayDLQ` (4), `tests/integration/test_pipeline_e2e.py` (malformed record reaches DLQ, healthy traffic continues).

## Stage 10 — DLQ Replay

Status: COMPLETE

Implemented: `services/dlq_replayer/` — `read_dlq` (no consumer group), filters by event/DLQ id, topic, partition, offset and error type; JSON `--patch`; re-validation; `--dry-run`; CLI `python -m services.dlq_replayer list|inspect|replay`.

Tests: `tests/unit/test_dlq_replayer.py` (13), `tests/integration/test_pipeline_e2e.py` (DLQ → patched replay → processed).

## Stage 11 — REST API

Status: COMPLETE

Implemented: `services/api/` (FastAPI): `/health`, `/ready`, `/api/v1/market`, `/api/v1/market/{symbol}`, `/api/v1/market/{symbol}/metrics`, `/api/v1/market/{symbol}/signal`, `/api/v1/signals?limit=`, `/api/v1/system`, `/metrics`. Symbol validation (422), 404 for unknown, 503 `STATE_UNAVAILABLE` when Redis is down, CORS from config. Reads Redis only.

Tests: `tests/unit/test_api.py` (33, includes WebSocket tests).

## Stage 12 — API WebSocket

Status: COMPLETE

Implemented: `/ws/market` via `services/api/hub.py` — welcome with known symbols, subscribe/unsubscribe/ping, snapshot on subscribe, Redis polling for market updates (send on change), signals pushed from the API's own Kafka consumer (`market-api-<uuid>`), per-client symbol limit, message size limit, typed error frames, slow-client eviction.

Tests: `tests/unit/test_api.py` (protocol, errors, limits, slow client).

## Stage 13 — Frontend

Status: COMPLETE

Implemented: `frontend/` React 19 + TypeScript + Vite + Recharts dashboard — market table, price chart, rolling volatility / z-score chart with threshold bands, instrument panel, live alert feed, system status, connection indicator with backoff reconnect. Talks only to the API (REST + WebSocket). Production image: nginx (`frontend/Dockerfile`).

Tests: `frontend/src/lib/store.test.ts` (6, vitest); `tsc -b` and `vite build` pass. Verified live in a browser against the running pipeline.

## Stage 14 — Observability

Status: COMPLETE

Implemented: Prometheus metrics for gateway (`:8002/metrics`), processor (`:8003/metrics`) and API (`/metrics`), including counters for every data-quality outcome, consumer lag per partition, Redis latency, record processing time and end-to-end `pipeline_ingest_to_processed_seconds`. Prometheus scrape configs for Docker (`prometheus.yml`) and native runs (`prometheus.local.yml`). Provisioned Grafana dashboard `infrastructure/grafana/dashboards/market-streaming.json` (16 panels).

Verified: Prometheus scraped all three targets as `up`; the Grafana dashboard displayed live values (ingest ≈ 38 msg/s, processed ≈ 37 ev/s, p99 ingest→processed ≈ 4.6 ms, lag 0) on 2026-12-19.

## Stage 15 — Failure Testing

Status: COMPLETE

Tests: `tests/integration/test_failure_modes.py` — processor SIGKILL with uncommitted work + restart (no loss, at-least-once re-delivery verified via window observation count), Redis outage and recovery, 50k-event burst with lag build-up and catch-up. Results and the full failure matrix: `docs/failure-modes.md`.

## Stage 16 — Load Testing

Status: COMPLETE

Implemented: `load-tests/run_load_test.py` — multi-process producers on a dedicated `load.ticks` topic, real processor subprocesses, Prometheus histogram-delta percentiles over the steady window, CPU/RSS, drain time, JSON results.

Baseline (per-event Redis writes, 1 processor): keeps up at 1k ev/s (p50 5.4 / p95 8.1 / p99 9.8 ms); saturates at ~5.6k ev/s. Results: `load-tests/results/baseline.json`, `docs/performance.md`.

## Stage 17 — Performance Optimization

Status: COMPLETE

Bottleneck: ≥ 2 sequential Redis round trips per event. Change: batched Redis writes per poll batch (ADR-021), now the default. Result: ~40k ev/s per processor (≈7×), 10k ev/s with p99 9.96 ms and zero lag; 3 processors sustain 50k ev/s with p99 14.1 ms. Results: `load-tests/results/batched.json`, `batched-3proc.json`, `docs/performance.md`.

## Stage 18 — Final Documentation

Status: COMPLETE

README rewritten (quick start for Docker and native, services, topics, Redis layout, API and WebSocket protocol, statistics model, DLQ tooling, observability, benchmarks, limitations). Added `docs/performance.md`, `docs/failure-modes.md`, ADR-018 … ADR-021, Apache-2.0 `LICENSE` (kept from the GitHub repository), corrected `.env.example`.

Final verification (2026-12-19): ruff format + lint clean, mypy strict clean, 322 unit tests and 30 integration tests passing, frontend type-check / tests / build passing.

---

# Completed Stages

- Stage 0 — Project Bootstrap (2026-09-04)
- Stage 1 — Infrastructure (2026-09-04)
- Stage 2 — Event Contracts (2026-09-04)
- Stage 3 — Market Simulator (2026-09-04)
- Stage 4 — Feed Gateway (2026-09-04)
- Stage 5 — Stream Processor (2026-09-04)
- Stage 6 — Redis Materialization (2026-12-19)
- Stage 7 — Statistical Engine (2026-12-19)
- Stage 8 — Signal Generation (2026-12-19)
- Stage 9 — Dead Letter Queue (2026-12-19)
- Stage 10 — DLQ Replay (2026-12-19)
- Stage 11 — REST API (2026-12-19)
- Stage 12 — API WebSocket (2026-12-19)
- Stage 13 — Frontend (2026-12-19)
- Stage 14 — Observability (2026-12-19)
- Stage 15 — Failure Testing (2026-12-19)
- Stage 16 — Load Testing (2026-12-19)
- Stage 17 — Performance Optimization (2026-12-19)
- Stage 18 — Final Documentation (2026-12-19)

---

# Current Blockers

None.

---

# Known Technical Debt

- **Docker Compose `app` profile not verified.** `docker-compose.yml` defines simulator, feed-gateway, stream-processor, api and frontend services (`docker compose --profile app up`), and the images are defined in `Dockerfile` / `frontend/Dockerfile`, but Docker was unavailable during Stages 6–18, so these were not built or run. Infrastructure services from Stage 1 were verified earlier.
- Rolling statistics are in memory only; not checkpointed across restarts (`docs/failure-modes.md`).
- The Feed Gateway has no spill buffer for prolonged Kafka outages.
- A signal whose async publish fails during the pre-commit flush is counted but not retried.
- Load tests run on a single laptop; production-like durability settings (RF=3, Redis AOF) are not benchmarked.

---

# Important Implementation Notes

The agent should preserve the architectural decisions in:

```text
docs/decisions.md
```

Any decision that materially changes the architecture should be recorded before or alongside the implementation.

---

# Change Log

## Stages 6–18 Completed (2026-12-19)

Redis materialization of market/metrics/signal state, rolling log-return volatility model with z-score signals, DLQ routing from gateway and processor with bounded retries, DLQ replayer CLI with patching, FastAPI REST + WebSocket API, React dashboard, Prometheus metrics and Grafana dashboard, failure-mode tests (crash, Redis outage, burst), load-test harness and measured optimization (batched Redis writes, ≈7× throughput). 322 unit + 30 integration tests passing.

## Stage 4 Completed (2026-09-04)

Implemented the Feed Gateway service connecting to the Market Simulator over WebSocket, validating and normalizing incoming market events into canonical `MarketEvent` payloads, stamping UTC ingestion timestamps, and asynchronously publishing valid records to Kafka topic `market.ticks` with `key = symbol.encode("utf-8")`. Includes bounded exponential backoff with jitter, automatic resubscription after reconnect, invalid message dropping with error boundary hooks for Stage 9 DLQ integration, 27 unit tests, and 4 end-to-end integration tests running against real Kafka and Simulator. 200 total project tests passing.

## Stage 3 Completed (2026-09-04)

Implemented realistic standalone market data simulator exposing a WebSocket feed. Features Geometric Brownian Motion price simulation across 8 configurable symbols, deterministic seeding, configurable anomaly injection (volatility spikes, volume spikes, duplicates, out-of-order events, malformed payloads), and WebSocket server supporting dynamic client symbol subscriptions and multi-client broadcast. Added 59 tests (50 unit, 9 integration) for 169 passing tests total.

## Stage 2 Completed (2026-09-04)

Implemented canonical `MarketEvent`, `SignalEvent`, and `DLQEvent` Pydantic v2 models in `shared/models.py` following `docs/event-schema.md` exactly. Added 103 unit tests covering all valid/invalid scenarios, serialization round-trips, UTC timestamp enforcement, and enum completeness. `make check` passes cleanly (format, lint, typecheck, 103 tests).

## Stage 1 Completed (2026-09-04)

Completed Docker Compose infrastructure for Kafka (KRaft), Redis, Prometheus, and Grafana, including automated topic provisioning, health checks, persistent volumes, and integration test suite.

## Stage 0 Completed (2026-09-04)

Completed repository bootstrap, environment tooling, Makefile, test suite, and doc structure.

## Initial

Created the implementation tracking document.