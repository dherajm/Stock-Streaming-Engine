# Fault-Tolerant Real-Time Market Data Streaming Platform

[![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org/downloads/)
[![Code Style: Ruff](https://img.shields.io/badge/code%20style-ruff-000000.svg)](https://github.com/astral-sh/ruff)
[![Type Checked: Mypy](https://img.shields.io/badge/type%20checked-mypy-blue.svg)](https://mypy.readthedocs.io/)

A distributed, low-latency streaming platform designed for ingesting live market data, processing it in real time, maintaining low-latency materialized state, detecting statistical volatility anomalies, and exposing insights through a live API and interactive dashboard.

---

## 1. Authoritative Architecture

```text
Market Data Simulator
        │
        │ WebSocket
        ▼
Feed Gateway
        │
        │ canonical MarketEvent
        ▼
Kafka: market.ticks (key = symbol)
        │
        ▼
Stream Processor (consumer group)
        │
        ├──────────────► Redis (materialized state)
        │
        └──────────────► Kafka: market.signals
                              │
                              ▼
                         API / WebSocket
                              │
                              ▼
                           Frontend Dashboard
```

Permanent message processing failures are isolated via Dead Letter Queue:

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

## 2. Core Architectural Principles

1. **Kafka is the durable event backbone:** Canonical, append-only event stream.
2. **Redis is a materialized view:** Fast, low-latency cache of current state; disposable and reconstructable from Kafka replay.
3. **Partition by symbol:** `market.ticks` uses `key = symbol` to preserve per-instrument ordering while allowing parallel processing across symbols.
4. **At-least-once delivery:** Handled via deduplication and idempotent processing.
5. **Lightweight ingestion:** Feed Gateway validates, normalizes, and publishes events; expensive statistical analytics belong in the Stream Processor.
6. **Isolated failure handling:** Permanent malformed/poison messages route to `market.dlq` without blocking healthy stream traffic.
7. **Measured performance:** Latencies (p50, p95, p99) and throughput are rigorously measured and benchmarked.

---

## 3. Repository Structure

```text
.
├── AGENTS.md                   # System rules, guidelines, and operating standards
├── README.md                   # Project overview and quick start guide
├── .env.example                # Environment variables template
├── .gitignore                  # Git ignore rules
├── Makefile                    # Development tasks automation
├── pyproject.toml              # Build system, dependencies, and tooling configs
├── requirements.txt            # Runtime dependencies
├── requirements-dev.txt        # Development and testing dependencies
├── docs/                       # Authoritative documentation specifications
│   ├── architecture.md         # System architecture specification
│   ├── decisions.md            # Architecture decision records (ADRs)
│   ├── event-schema.md         # Canonical event schemas and data contracts
│   ├── implementation-plan.md  # Step-by-step staged implementation plan
│   ├── implementation-status.md# Current status and stage completion tracking
│   └── requirements.md         # Detailed functional and non-functional requirements
├── services/                   # Backend services
│   ├── feed_gateway/           # WebSocket ingestion -> Kafka producer
│   ├── stream_processor/       # Stateful Kafka consumer + statistical engine
│   ├── api/                    # FastAPI REST & WebSocket streaming server
│   └── dlq_replayer/           # Dead Letter Queue inspection and replay tool
├── shared/                     # Shared models, schemas, and utilities
├── simulator/                  # Standalone WebSocket market data simulator
├── infrastructure/             # Docker Compose, Kafka, Redis, Prometheus, Grafana
├── frontend/                   # React + TypeScript live dashboard
├── load-tests/                 # Load testing and benchmarking scripts
└── tests/                      # Automated test suite
    ├── conftest.py             # Pytest configuration and shared fixtures
    ├── unit/                   # Unit test cases
    └── integration/            # Integration test cases
```

---

## 4. Development Setup

### Prerequisites

- **Python 3.12+** (managed via `uv` or system Python)
- **Make**
- **Docker & Docker Compose** (for future stages)

### Quick Start

1. **Clone the repository:**
   ```bash
   git clone <repo-url>
   cd "Stock Streaming Engine"
   ```

2. **Copy environment variables:**
   ```bash
   cp .env.example .env
   ```

3. **Install dependencies and create virtual environment:**
   ```bash
   make install
   ```

4. **Verify environment and tests:**
   ```bash
   make check
   ```

---

## 5. Development Commands

| Command | Description |
|---|---|
| `make venv` | Create `.venv` virtual environment (uses Python 3.12) |
| `make install` | Install project and development dependencies in editable mode |
| `make test` | Run pytest test suite |
| `make test-cov` | Run pytest with test coverage report |
| `make lint` | Run Ruff static analysis |
| `make format` | Automatically format code using Ruff |
| `make format-check` | Check code formatting without applying changes |
| `make typecheck` | Run Mypy static type checker |
| `make check` | Run all checks (`format-check`, `lint`, `typecheck`, `test`) |
| `make clean` | Clean virtual environment, build artifacts, and caches |

---

## 6. Implementation Status

Current stage: **Stage 0 — Project Bootstrap (COMPLETE)**

For details on progress and completed stages, consult [docs/implementation-status.md](docs/implementation-status.md).
