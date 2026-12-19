"""State management and event ordering / deduplication for the Stream Processor.

Maintains per-symbol in-memory state, detects duplicates using a bounded LRU
set, and identifies out-of-order sequence progression per ADR-003, ADR-004, and ADR-016.
"""

from __future__ import annotations

import logging
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import TYPE_CHECKING

from shared.models import MarketEvent, SignalEvent

if TYPE_CHECKING:
    from services.stream_processor.statistics import StatsSnapshot

logger = logging.getLogger(__name__)


class ProcessingStatus(StrEnum):
    """Result status of processing a single market tick event."""

    PROCESSED = "PROCESSED"
    DUPLICATE = "DUPLICATE"
    OUT_OF_ORDER = "OUT_OF_ORDER"
    INVALID_PAYLOAD = "INVALID_PAYLOAD"
    PROCESSING_ERROR = "PROCESSING_ERROR"


@dataclass(frozen=True)
class ProcessingResult:
    """Encapsulates the outcome of processing a market event."""

    status: ProcessingStatus
    symbol: str
    event: MarketEvent | None = None
    change_pct: Decimal | None = None
    error_message: str | None = None
    processed_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    stats: StatsSnapshot | None = None
    signal: SignalEvent | None = None
    dlq_error_type: str | None = None


class BoundedIdSet:
    """Fixed-capacity ordered set for duplicate event ID detection.

    Evicts oldest entries once capacity is exceeded to bound memory usage.
    """

    def __init__(self, capacity: int = 10000) -> None:
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self._capacity = capacity
        self._items: OrderedDict[str, None] = OrderedDict()

    def __contains__(self, item: str) -> bool:
        return item in self._items

    def __len__(self) -> int:
        return len(self._items)

    def add(self, item: str) -> bool:
        """Add an item to the set.

        Returns True if item was newly added, False if it was already present.
        """
        if item in self._items:
            # Move to end to mark recently seen
            self._items.move_to_end(item)
            return False

        if len(self._items) >= self._capacity:
            # Evict oldest (FIFO)
            self._items.popitem(last=False)

        self._items[item] = None
        return True


@dataclass
class SymbolState:
    """In-memory state maintained independently for each instrument symbol."""

    symbol: str
    last_price: Decimal | None = None
    previous_price: Decimal | None = None
    last_change_pct: Decimal | None = None
    last_quantity: Decimal | None = None
    last_event_time: datetime | None = None
    last_provider_sequence: int | None = None
    last_event_id: str | None = None
    events_processed: int = 0
    duplicates_detected: int = 0
    out_of_order_detected: int = 0
    recent_event_ids: BoundedIdSet = field(default_factory=BoundedIdSet)


class StateStore:
    """Store managing per-symbol state and enforcing processing semantics."""

    def __init__(self, duplicate_history_size: int = 10000) -> None:
        self._duplicate_history_size = duplicate_history_size
        self._states: dict[str, SymbolState] = {}

    def get_symbol_state(self, symbol: str) -> SymbolState | None:
        """Retrieve state for a given symbol, or None if not yet observed."""
        return self._states.get(symbol)

    def get_or_create_symbol_state(self, symbol: str) -> SymbolState:
        """Retrieve or initialize state for a given symbol."""
        if symbol not in self._states:
            self._states[symbol] = SymbolState(
                symbol=symbol,
                recent_event_ids=BoundedIdSet(self._duplicate_history_size),
            )
        return self._states[symbol]

    def get_all_symbols(self) -> list[str]:
        """Return all tracked instrument symbols."""
        return list(self._states.keys())

    def reset(self) -> None:
        """Clear all symbol state."""
        self._states.clear()

    def process_event(self, event: MarketEvent) -> ProcessingResult:
        """Process a validated MarketEvent and update symbol state.

        Processing sequence (§11, Stage 5):
        1. Duplicate check (by event_id)
        2. Sequence order check (by provider_sequence)
        3. Advance state (prices, sequence, timestamps)

        State is only advanced when the event is accepted as a normal, valid,
        in-order event.
        """
        symbol = event.symbol
        state = self.get_or_create_symbol_state(symbol)
        now = datetime.now(UTC)

        # 1. Duplicate check by event_id
        if event.event_id in state.recent_event_ids:
            state.duplicates_detected += 1
            logger.debug(
                "Duplicate event detected for %s: event_id=%s",
                symbol,
                event.event_id,
            )
            return ProcessingResult(
                status=ProcessingStatus.DUPLICATE,
                symbol=symbol,
                event=event,
                error_message=f"Duplicate event_id: {event.event_id}",
                processed_at=now,
            )

        # 2. Ordering check by provider_sequence
        if state.last_provider_sequence is not None:
            if event.provider_sequence == state.last_provider_sequence:
                # Same sequence replayed under different ID
                state.duplicates_detected += 1
                logger.debug(
                    "Duplicate provider sequence for %s: seq=%d",
                    symbol,
                    event.provider_sequence,
                )
                return ProcessingResult(
                    status=ProcessingStatus.DUPLICATE,
                    symbol=symbol,
                    event=event,
                    error_message=f"Duplicate provider_sequence: {event.provider_sequence}",
                    processed_at=now,
                )
            if event.provider_sequence < state.last_provider_sequence:
                # Out-of-order sequence regression
                state.out_of_order_detected += 1
                logger.debug(
                    "Out-of-order event for %s: seq=%d (latest=%d)",
                    symbol,
                    event.provider_sequence,
                    state.last_provider_sequence,
                )
                return ProcessingResult(
                    status=ProcessingStatus.OUT_OF_ORDER,
                    symbol=symbol,
                    event=event,
                    error_message=(
                        f"Out-of-order sequence: {event.provider_sequence} "
                        f"< {state.last_provider_sequence}"
                    ),
                    processed_at=now,
                )

        # 3. Accepted normal event: update state
        previous_price = state.last_price
        if previous_price is not None and previous_price > Decimal("0"):
            change = ((event.price - previous_price) / previous_price) * Decimal("100")
            change_pct = round(change, 4)
        else:
            change_pct = None

        state.recent_event_ids.add(event.event_id)
        state.previous_price = previous_price
        state.last_price = event.price
        state.last_change_pct = change_pct
        state.last_quantity = event.quantity
        state.last_event_time = event.event_time
        state.last_provider_sequence = event.provider_sequence
        state.last_event_id = event.event_id
        state.events_processed += 1

        return ProcessingResult(
            status=ProcessingStatus.PROCESSED,
            symbol=symbol,
            event=event,
            change_pct=change_pct,
            processed_at=now,
        )
