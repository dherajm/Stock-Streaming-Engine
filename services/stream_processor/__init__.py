"""Stream Processor service package.

Provides stateful stream processing of market ticks from Kafka, maintaining
per-symbol in-memory state, detecting duplicates, and identifying out-of-order events.
"""

from __future__ import annotations

from services.stream_processor.config import ProcessorConfig, get_config
from services.stream_processor.processor import ProcessorMetrics, StreamProcessor
from services.stream_processor.repository import RedisMarketStateRepository
from services.stream_processor.state import (
    BoundedIdSet,
    ProcessingResult,
    ProcessingStatus,
    StateStore,
    SymbolState,
)
from shared.models import MarketState

__all__ = [
    "BoundedIdSet",
    "MarketState",
    "ProcessingResult",
    "ProcessingStatus",
    "ProcessorConfig",
    "ProcessorMetrics",
    "RedisMarketStateRepository",
    "StateStore",
    "StreamProcessor",
    "SymbolState",
    "get_config",
]
