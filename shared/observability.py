"""Small observability helpers shared by all services.

Each long-running service exposes Prometheus metrics over HTTP. The Feed Gateway
and Stream Processor start a dedicated metrics server; the API mounts
``/metrics`` inside FastAPI.
"""

from __future__ import annotations

import logging

from prometheus_client import disable_created_metrics, start_http_server

# The *_created series add noise without value for this project.
disable_created_metrics()  # type: ignore[no-untyped-call]

logger = logging.getLogger(__name__)

# Latency buckets from 100µs to 60s — fine enough for in-process work
# (sub-millisecond) and end-to-end pipeline latency under backpressure.
LATENCY_BUCKETS: tuple[float, ...] = (
    0.0001, 0.0002, 0.0003, 0.0005, 0.00075,
    0.001, 0.0015, 0.002, 0.003, 0.005, 0.0075,
    0.01, 0.015, 0.02, 0.03, 0.05, 0.075,
    0.1, 0.15, 0.2, 0.3, 0.5, 0.75,
    1.0, 1.5, 2.0, 3.0, 5.0, 7.5,
    10.0, 15.0, 20.0, 30.0, 60.0,
)  # fmt: skip

_started_ports: set[int] = set()


def start_metrics_server(port: int, addr: str = "0.0.0.0") -> None:
    """Start the Prometheus HTTP exporter once per port (idempotent)."""
    if port in _started_ports:
        return
    start_http_server(port, addr=addr)
    _started_ports.add(port)
    logger.info("Prometheus metrics exposed on http://%s:%d/metrics", addr, port)
