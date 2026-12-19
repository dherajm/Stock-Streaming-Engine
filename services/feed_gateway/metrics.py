"""Prometheus metrics for the Feed Gateway (Stage 14)."""

from __future__ import annotations

from prometheus_client import Counter, Gauge

MESSAGES_RECEIVED = Counter("gateway_messages_received_total", "WebSocket messages received")
EVENTS_PUBLISHED = Counter(
    "gateway_events_published_total", "Canonical MarketEvents published to market.ticks"
)
VALIDATION_ERRORS = Counter(
    "gateway_validation_errors_total", "Messages rejected by validation", ["error_type"]
)
DLQ_EVENTS = Counter("gateway_dlq_events_total", "Messages published to market.dlq", ["error_type"])
DLQ_PUBLISH_ERRORS = Counter("gateway_dlq_publish_errors_total", "Failed DLQ publishes")
RECONNECTS = Counter("gateway_reconnects_total", "Upstream WebSocket reconnect attempts")
DELIVERY_ERRORS = Counter("gateway_kafka_delivery_errors_total", "Failed market.ticks deliveries")
CONNECTED = Gauge("gateway_upstream_connected", "1 when connected to the upstream feed")
