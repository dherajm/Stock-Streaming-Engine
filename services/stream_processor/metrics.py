"""Prometheus metrics for the Stream Processor (Stage 14)."""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

from shared.observability import LATENCY_BUCKETS

EVENTS_CONSUMED = Counter(
    "processor_events_consumed_total", "Valid MarketEvents consumed from market.ticks"
)
EVENTS_PROCESSED = Counter(
    "processor_events_processed_total", "Events accepted and applied to state"
)
DUPLICATES = Counter("processor_duplicates_total", "Duplicate events detected and ignored")
OUT_OF_ORDER = Counter("processor_out_of_order_total", "Out-of-order events detected")
INVALID_EVENTS = Counter(
    "processor_invalid_events_total", "Permanently invalid payloads", ["error_type"]
)
PROCESSING_ERRORS = Counter(
    "processor_processing_errors_total", "Processing attempts that raised an exception"
)
DLQ_EVENTS = Counter("processor_dlq_events_total", "Events published to market.dlq", ["error_type"])
SIGNALS = Counter("processor_signals_total", "Volatility signals generated", ["symbol"])
KAFKA_PUBLISH_ERRORS = Counter(
    "processor_kafka_publish_errors_total", "Failed asynchronous publishes to Kafka"
)
REDIS_ERRORS = Counter("processor_redis_errors_total", "Failed Redis materialization writes")
REDIS_LATENCY = Histogram(
    "processor_redis_write_seconds",
    "Latency of Redis materialization writes",
    buckets=LATENCY_BUCKETS,
)
PROCESSING_LATENCY = Histogram(
    "processor_record_processing_seconds",
    "In-process time to handle one Kafka record (excluding Redis)",
    buckets=LATENCY_BUCKETS,
)
PIPELINE_LATENCY = Histogram(
    "pipeline_ingest_to_processed_seconds",
    "Time from gateway ingest_time to processor acceptance",
    buckets=LATENCY_BUCKETS,
)
CONSUMER_LAG = Gauge(
    "processor_consumer_lag", "Records behind the partition high-water mark", ["partition"]
)
ASSIGNED_PARTITIONS = Gauge("processor_assigned_partitions", "Partitions assigned to this instance")
