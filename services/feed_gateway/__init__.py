"""Feed Gateway service package.

Provides WebSocket ingestion from market data sources, validation,
normalization to canonical MarketEvent, and durable publication to Kafka.
"""

from __future__ import annotations

from services.feed_gateway.config import GatewayConfig, get_config
from services.feed_gateway.gateway import ConnectionState, FeedGateway, GatewayMetrics
from services.feed_gateway.normalizer import ValidationFailure, normalize_and_validate
from services.feed_gateway.producer import GatewayKafkaProducer

__all__ = [
    "ConnectionState",
    "FeedGateway",
    "GatewayConfig",
    "GatewayKafkaProducer",
    "GatewayMetrics",
    "ValidationFailure",
    "get_config",
    "normalize_and_validate",
]
