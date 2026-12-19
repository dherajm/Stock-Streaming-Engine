"""Shared validation-error classification for canonical market events.

Both the Feed Gateway (WebSocket input) and the Stream Processor (Kafka input)
must classify permanently invalid events into the stable DLQ error taxonomy of
docs/event-schema.md §23. Keeping the logic here guarantees both services use
the same categories.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from pydantic import ValidationError

from shared.models import DLQErrorType, MarketEvent


def categorize_validation_error(err: ValidationError) -> DLQErrorType:
    """Classify a Pydantic ValidationError into a canonical DLQErrorType."""
    for error in err.errors():
        loc = error.get("loc", ())
        field_name = str(loc[0]) if loc else ""
        msg = error.get("msg", "").lower()
        err_type = error.get("type", "").lower()

        if "missing" in err_type or "missing" in msg:
            return DLQErrorType.MISSING_REQUIRED_FIELD
        if field_name == "price" or "price" in msg:
            return DLQErrorType.INVALID_PRICE
        if field_name == "quantity" or "quantity" in msg:
            return DLQErrorType.INVALID_QUANTITY
        if field_name in ("event_time", "ingest_time") or "timestamp" in msg or "datetime" in msg:
            return DLQErrorType.INVALID_TIMESTAMP
        if field_name == "event_type" or "event_type" in msg:
            return DLQErrorType.UNSUPPORTED_EVENT_TYPE

    return DLQErrorType.SCHEMA_VALIDATION


@dataclass(frozen=True)
class PayloadFailure:
    """A permanent failure to decode a Kafka payload into a MarketEvent."""

    error_type: DLQErrorType
    error_message: str
    payload: dict[str, Any] | str
    event_id: str | None


def decode_market_event(raw: bytes) -> tuple[MarketEvent | None, PayloadFailure | None]:
    """Decode a Kafka record value into a MarketEvent or a classified failure.

    Never raises for bad input: every failure is a permanent, classified
    ``PayloadFailure`` that preserves the original payload for the DLQ.
    """
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        return None, PayloadFailure(
            DLQErrorType.SCHEMA_VALIDATION, f"Payload is not valid UTF-8: {exc}", repr(raw), None
        )

    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        return None, PayloadFailure(
            DLQErrorType.SCHEMA_VALIDATION, f"Invalid JSON: {exc}", text, None
        )

    if not isinstance(data, dict):
        return None, PayloadFailure(
            DLQErrorType.SCHEMA_VALIDATION,
            f"JSON root must be an object, got {type(data).__name__}",
            text,
            None,
        )

    event_id = data.get("event_id") if isinstance(data.get("event_id"), str) else None
    try:
        return MarketEvent.model_validate(data), None
    except ValidationError as exc:
        return None, PayloadFailure(categorize_validation_error(exc), str(exc), data, event_id)
