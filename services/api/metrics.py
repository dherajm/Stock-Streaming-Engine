"""Prometheus metrics for the API service (Stage 14)."""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

from shared.observability import LATENCY_BUCKETS

REQUESTS = Histogram(
    "api_request_seconds",
    "HTTP request latency",
    ["method", "route", "status"],
    buckets=LATENCY_BUCKETS,
)
REDIS_ERRORS = Counter("api_redis_errors_total", "Redis errors while serving requests")
WS_CLIENTS = Gauge("api_ws_clients", "Connected WebSocket clients")
WS_MESSAGES = Counter("api_ws_messages_sent_total", "WebSocket messages sent", ["type"])
WS_CLIENT_ERRORS = Counter(
    "api_ws_client_errors_total", "Structured errors returned to clients", ["code"]
)
WS_SLOW_DISCONNECTS = Counter(
    "api_ws_slow_client_disconnects_total", "Clients dropped for not keeping up"
)
SIGNALS_RECEIVED = Counter("api_signals_received_total", "SignalEvents consumed from Kafka")
