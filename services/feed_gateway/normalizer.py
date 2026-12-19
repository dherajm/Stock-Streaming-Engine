"""Validation and normalization logic for Feed Gateway.

Converts raw incoming payloads into canonical MarketEvent instances,
populating ingest_time, preserving or generating event IDs, and categorizing
validation failures cleanly for error tracking and future DLQ integration.

Reference: docs/event-schema.md §7–§13, docs/decisions.md ADR-005
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from pydantic import ValidationError

from shared.models import DLQErrorType, MarketEvent
from shared.validation import categorize_validation_error


@dataclass(frozen=True)
class ValidationFailure:
    """Captures metadata regarding an invalid message received by the gateway."""

    raw_payload: str
    error_type: DLQErrorType
    error_message: str
    failed_at: datetime


_categorize_validation_error = categorize_validation_error


def normalize_and_validate(
    raw: str | bytes | dict[str, Any],
    ingest_time: datetime | None = None,
) -> tuple[MarketEvent | None, ValidationFailure | None]:
    """Normalize and validate a raw market feed event.

    Args:
        raw: Raw JSON string, UTF-8 encoded bytes, or pre-parsed dictionary.
        ingest_time: Gateway receipt timestamp. If None, defaults to current UTC time.

    Returns:
        A tuple of (MarketEvent, None) on success, or (None, ValidationFailure) on failure.
    """
    now = ingest_time if ingest_time is not None else datetime.now(UTC)

    if isinstance(raw, bytes):
        try:
            raw_str = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            return None, ValidationFailure(
                raw_payload=repr(raw),
                error_type=DLQErrorType.SCHEMA_VALIDATION,
                error_message=f"Payload is not valid UTF-8: {exc}",
                failed_at=now,
            )
    elif isinstance(raw, str):
        raw_str = raw
    elif isinstance(raw, dict):
        raw_str = json.dumps(raw)
    else:
        return None, ValidationFailure(
            raw_payload=repr(raw),
            error_type=DLQErrorType.SCHEMA_VALIDATION,
            error_message=f"Unsupported raw payload type: {type(raw).__name__}",
            failed_at=now,
        )

    # 1. Parse JSON
    try:
        data: dict[str, Any] = json.loads(raw_str)
    except json.JSONDecodeError as exc:
        return None, ValidationFailure(
            raw_payload=raw_str,
            error_type=DLQErrorType.SCHEMA_VALIDATION,
            error_message=f"Invalid JSON: {exc}",
            failed_at=now,
        )

    if not isinstance(data, dict):
        return None, ValidationFailure(
            raw_payload=raw_str,
            error_type=DLQErrorType.SCHEMA_VALIDATION,
            error_message=f"JSON root must be an object, got {type(data).__name__}",
            failed_at=now,
        )

    # 2. Normalization:
    # - Ensure ingest_time is set by the gateway (§5.2)
    data["ingest_time"] = now

    # - Preserve existing event_id or generate one if missing/empty (§4)
    if not data.get("event_id"):
        data["event_id"] = str(uuid.uuid4())

    # - Normalize symbol whitespace and uppercase
    if isinstance(data.get("symbol"), str):
        data["symbol"] = data["symbol"].strip().upper()

    # 3. Validation via canonical MarketEvent model
    try:
        event = MarketEvent(**data)
        return event, None
    except ValidationError as exc:
        err_type = _categorize_validation_error(exc)
        return None, ValidationFailure(
            raw_payload=raw_str,
            error_type=err_type,
            error_message=str(exc),
            failed_at=now,
        )
    except Exception as exc:
        return None, ValidationFailure(
            raw_payload=raw_str,
            error_type=DLQErrorType.PROCESSING_ERROR,
            error_message=f"Unexpected error during event validation: {exc}",
            failed_at=now,
        )
