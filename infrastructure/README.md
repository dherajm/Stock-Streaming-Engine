# Infrastructure

This directory contains container definitions, monitoring configurations, and provisioning scripts for the local infrastructure.

## Services

| Service | Container Name | Image | Port (Host) | Description |
|---|---|---|---|---|
| **Kafka** | `market-kafka` | `apache/kafka:3.8.0` | `9092` | KRaft-mode single-broker durable event backbone |
| **Kafka Init** | `market-kafka-init` | `apache/kafka:3.8.0` | - | Automated topic provisioning (`market.ticks`, `market.signals`, `market.dlq`) |
| **Redis** | `market-redis` | `redis:7.4-alpine` | `6379` | In-memory materialized state view |
| **Prometheus** | `market-prometheus` | `prom/prometheus:v2.54.0` | `9090` | Metrics scraping and timeseries database |
| **Grafana** | `market-grafana` | `grafana/grafana:11.1.0` | `3000` | Operational dashboards and metrics visualization |

## Kafka Topics

| Topic | Default Partitions | Key | Purpose |
|---|---|---|---|
| `market.ticks` | 6 | `symbol` | Authoritative raw/normalized tick stream |
| `market.signals` | 6 | `symbol` | Derived statistical anomaly signals |
| `market.dlq` | 6 | `symbol` (or deterministic) | Dead Letter Queue for permanently failed messages |

## Directory Structure

```text
infrastructure/
├── README.md
├── prometheus/
│   ├── prometheus.yml                  # Docker scrape config (service names + host.docker.internal)
│   └── prometheus.local.yml            # Native scrape config (localhost:8000/8002/8003)
└── grafana/
    ├── dashboards/
    │   └── market-streaming.json       # "Market Streaming Platform" dashboard (uid market-streaming)
    └── provisioning/
        ├── datasources/
        │   └── prometheus.yml          # datasource uid "prometheus", url from $PROMETHEUS_URL
        └── dashboards/
            └── dashboards.yml          # file provider, path from $GRAFANA_DASHBOARDS_PATH
```

## Scrape targets

| Job | Target | Metrics |
|---|---|---|
| feed gateway | `:8002/metrics` | `gateway_*` |
| stream processor | `:8003/metrics` | `processor_*`, `pipeline_ingest_to_processed_seconds` |
| API | `:8000/metrics` | `api_*` |

## Running without Docker

All Stage 6–18 verification used natively installed Kafka 4.4, Redis 8.12,
Prometheus and Grafana 13.4 (Homebrew):

```bash
make topics                                   # create the three topics (6 partitions)
prometheus --config.file=infrastructure/prometheus/prometheus.local.yml \
           --web.listen-address=127.0.0.1:9090

PROMETHEUS_URL=http://127.0.0.1:9090 \
GRAFANA_DASHBOARDS_PATH="$PWD/infrastructure/grafana/dashboards" \
GF_PATHS_PROVISIONING="$PWD/infrastructure/grafana/provisioning" \
GF_AUTH_ANONYMOUS_ENABLED=true GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
grafana server --homepath "$(brew --prefix grafana)/share/grafana"
```

Grafana 12+ installs the Prometheus datasource plugin on first start; the
datasource reports "plugin not registered" until that finishes (about a
minute). Grafana 11 (used in Docker Compose) ships it built in.

## Management Commands

Use the project `Makefile`:

```bash
# Start all infrastructure services in background
make infra-up

# View service health and status
make infra-status

# Tail logs
make infra-logs

# Stop infrastructure services
make infra-down

# Clean reset (stop and destroy volumes)
make infra-clean

# Infrastructure + all application services (profile "app")
make app-up
```

Grafana admin credentials come from `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`
(see `.env.example`); change them before exposing Grafana anywhere.
