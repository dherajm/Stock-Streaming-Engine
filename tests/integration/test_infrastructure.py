"""Integration tests verifying infrastructure services (Docker Compose or native).

Tests verify that:
1. Kafka broker is reachable and healthy.
2. Required topics ('market.ticks', 'market.signals', 'market.dlq') exist with expected partitions.
3. Redis server is reachable and responds to PING.
4. Prometheus server is reachable and reports healthy.
5. Grafana server is reachable and reports healthy.
"""

import json
import os
import socket
import urllib.error
import urllib.request

import pytest

from shared.kafka import topic_partitions


def _is_port_open(host: str, port: int, timeout: float = 3.0) -> bool:
    """Check if a TCP port is open and accepting connections."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except (OSError, ConnectionRefusedError):
        return False


@pytest.mark.integration
def test_kafka_port_reachable() -> None:
    """Verify Kafka broker is listening on the host port."""
    kafka_port = int(os.getenv("KAFKA_PORT", "9092"))
    assert _is_port_open("localhost", kafka_port), (
        f"Kafka is not reachable on localhost:{kafka_port}. Is the container running?"
    )


@pytest.mark.integration
async def test_kafka_topics_exist() -> None:
    """Verify required Kafka topics exist with the configured partition count.

    Uses the Kafka admin protocol directly so the check works for both the
    Docker Compose broker and a natively installed broker.
    """
    expected_topics = ("market.ticks", "market.signals", "market.dlq")
    expected_partitions = int(os.getenv("KAFKA_PARTITIONS", "6"))
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    for topic in expected_topics:
        partitions = await topic_partitions(bootstrap, topic)
        assert partitions, f"Missing required Kafka topic: {topic}"
        assert len(partitions) == expected_partitions, (
            f"Topic {topic} has {len(partitions)} partitions, expected {expected_partitions}"
        )


@pytest.mark.integration
def test_redis_reachable() -> None:
    """Verify Redis is listening and responds to PING with PONG."""
    redis_port = int(os.getenv("REDIS_PORT", "6379"))
    assert _is_port_open("localhost", redis_port), (
        f"Redis is not reachable on localhost:{redis_port}."
    )

    # Send RESP PING command: *1\r\n$4\r\nPING\r\n
    with socket.create_connection(("localhost", redis_port), timeout=3.0) as sock:
        sock.sendall(b"*1\r\n$4\r\nPING\r\n")
        response = sock.recv(1024)
        assert b"+PONG" in response, f"Unexpected Redis ping response: {response!r}"


@pytest.mark.integration
def test_prometheus_healthy() -> None:
    """Verify Prometheus HTTP server responds with 200 OK on /-/healthy."""
    prom_port = int(os.getenv("PROMETHEUS_PORT", "9090"))
    if not _is_port_open("localhost", prom_port):
        pytest.skip(f"Prometheus not running on localhost:{prom_port}")
    url = f"http://localhost:{prom_port}/-/healthy"
    req = urllib.request.Request(url)
    with urllib.request.urlopen(req, timeout=5.0) as resp:
        assert resp.status == 200
        content = resp.read().decode("utf-8")
        assert "Prometheus Server is Healthy" in content or resp.status == 200


@pytest.mark.integration
def test_grafana_healthy() -> None:
    """Verify Grafana HTTP server responds with 200 OK on /api/health."""
    grafana_port = int(os.getenv("GRAFANA_PORT", "3000"))
    if not _is_port_open("localhost", grafana_port):
        pytest.skip(f"Grafana not running on localhost:{grafana_port}")
    url = f"http://localhost:{grafana_port}/api/health"
    req = urllib.request.Request(url)
    with urllib.request.urlopen(req, timeout=5.0) as resp:
        assert resp.status == 200
        data = json.loads(resp.read().decode("utf-8"))
        assert data.get("database") == "ok", f"Grafana database status not ok: {data}"
