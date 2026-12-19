"""Shared packages, models, utilities, and contracts."""

from shared.models import (
    CURRENT_SCHEMA_VERSION,
    SUPPORTED_SCHEMA_VERSIONS,
    DLQErrorType,
    DLQEvent,
    EventType,
    MarketEvent,
    MarketState,
    SignalEvent,
    SignalType,
)

__version__ = "0.1.0"

__all__ = [
    "CURRENT_SCHEMA_VERSION",
    "SUPPORTED_SCHEMA_VERSIONS",
    "DLQErrorType",
    "DLQEvent",
    "EventType",
    "MarketEvent",
    "MarketState",
    "SignalEvent",
    "SignalType",
]
