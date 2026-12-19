"""Market event generation engine.

This module implements the price model, sequence tracking, and test-scenario
injection logic for the simulator.  It is deliberately separated from the
WebSocket server so it can be unit-tested independently of any network code.

Price model
-----------
Each symbol maintains a current price.  On each tick, a log-return is drawn
from N(0, volatility) and the price is updated:

    P_t = P_{t-1} * exp(r_t)

where r_t ~ N(0, volatility).

This is a discrete-time Geometric Brownian Motion approximation that is
appropriate for a simulator.  It does NOT model real financial markets.

Scenario injection
------------------
On each generated event the engine may, based on the configured rates,
independently decide to:

    - apply a volatility spike (multiply |r| by spike_multiplier)
    - immediately re-emit the same event as a duplicate
    - emit an event with a deliberately reduced sequence number (out-of-order)
    - produce a malformed JSON payload instead of a valid MarketEvent

All decisions use a seeded ``random.Random`` instance for reproducibility.
"""

from __future__ import annotations

import json
import logging
import math
import random
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from shared.models import EventType, MarketEvent
from simulator.config import SimulatorConfig

logger = logging.getLogger(__name__)

# Multiplier applied to the volatility when a spike scenario fires.
_SPIKE_MULTIPLIER = 8.0


class SymbolState:
    """Per-symbol mutable state maintained by the engine.

    Attributes
    ----------
    symbol:
        The instrument identifier.
    price:
        Current mid-price.
    sequence:
        Monotonically increasing provider sequence number.
    """

    __slots__ = ("symbol", "price", "sequence")

    def __init__(self, symbol: str, initial_price: Decimal) -> None:
        self.symbol = symbol
        self.price = initial_price
        self.sequence: int = 0

    def next_sequence(self) -> int:
        """Increment and return the next sequence number."""
        self.sequence += 1
        return self.sequence


class SimulatorEngine:
    """Stateful market-event generator.

    Parameters
    ----------
    config:
        Simulator configuration.
    """

    def __init__(self, config: SimulatorConfig) -> None:
        self._config = config
        self._rng = random.Random(config.random_seed)  # seeded for reproducibility
        self._states: dict[str, SymbolState] = {}

        for symbol in config.symbols:
            initial_price = config.initial_prices.get(symbol, config.default_initial_price)
            self._states[symbol] = SymbolState(symbol, initial_price)

        logger.info(
            "SimulatorEngine initialised with %d symbols, seed=%s",
            len(self._states),
            config.random_seed,
        )

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def symbols(self) -> list[str]:
        """Return the configured symbol list."""
        return list(self._states.keys())

    def current_price(self, symbol: str) -> Decimal:
        """Return the current price for a symbol."""
        return self._states[symbol].price

    def generate_event(self, symbol: str) -> MarketEvent:
        """Generate a single valid MarketEvent for *symbol*.

        Advances the price model and sequence number.
        """
        state = self._states[symbol]
        new_price = self._next_price(state, spike=False)
        state.price = new_price
        seq = state.next_sequence()
        return self._build_event(symbol, new_price, seq)

    def generate_with_scenarios(self, symbol: str) -> list[str]:
        """Generate one or more wire-format payloads for *symbol*.

        The returned list normally contains a single JSON string.  It may
        contain two strings when a duplicate scenario fires, or a single
        malformed string when an invalid-event scenario fires.

        This is the method the WebSocket server calls to produce output for
        each symbol tick.
        """
        state = self._states[symbol]

        # Decide which scenarios apply this tick.
        is_spike = self._rng.random() < self._config.anomaly_rate
        is_duplicate = self._rng.random() < self._config.duplicate_rate
        is_out_of_order = self._rng.random() < self._config.out_of_order_rate
        is_invalid = self._rng.random() < self._config.invalid_event_rate

        # --- Malformed event --------------------------------------------
        if is_invalid:
            payload = self._build_malformed_payload(symbol)
            logger.debug("Injecting malformed event for %s", symbol)
            return [payload]

        # --- Normal / spike price update --------------------------------
        new_price = self._next_price(state, spike=is_spike)
        state.price = new_price

        # --- Sequence number -------------------------------------------
        if is_out_of_order and state.sequence > 1:
            # Deliberately use an older sequence number.
            seq = max(1, state.sequence - self._rng.randint(1, min(5, state.sequence)))
            state.next_sequence()  # real sequence still advances internally
            logger.debug("Injecting out-of-order sequence for %s (seq=%d)", symbol, seq)
        else:
            seq = state.next_sequence()

        event = self._build_event(symbol, new_price, seq)
        payload = event.to_kafka_payload().decode("utf-8")

        if is_spike:
            logger.debug("Injecting volatility spike for %s (seq=%d)", symbol, seq)

        # --- Duplicate -------------------------------------------------
        if is_duplicate:
            logger.debug("Injecting duplicate for %s (seq=%d)", symbol, seq)
            return [payload, payload]

        return [payload]

    def generate_burst(self, symbol: str) -> list[str]:
        """Generate a burst of events for *symbol*.

        Returns ``config.burst_size`` payloads without any scenario injection,
        advancing the price model continuously.
        """
        payloads: list[str] = []
        state = self._states[symbol]
        for _ in range(self._config.burst_size):
            new_price = self._next_price(state, spike=False)
            state.price = new_price
            seq = state.next_sequence()
            event = self._build_event(symbol, new_price, seq)
            payloads.append(event.to_kafka_payload().decode("utf-8"))
        return payloads

    # ------------------------------------------------------------------
    # Scenario helpers (callable directly for testing)
    # ------------------------------------------------------------------

    def generate_volatility_spike(self, symbol: str) -> MarketEvent:
        """Generate a single volatility-spike event for *symbol*."""
        state = self._states[symbol]
        new_price = self._next_price(state, spike=True)
        state.price = new_price
        seq = state.next_sequence()
        return self._build_event(symbol, new_price, seq)

    def generate_volume_spike(self, symbol: str) -> MarketEvent:
        """Generate a single large-quantity event for *symbol*."""
        state = self._states[symbol]
        new_price = self._next_price(state, spike=False)
        state.price = new_price
        seq = state.next_sequence()
        # Override quantity with a large value.
        large_qty = self._config.quantity_max * Decimal("10")
        return self._build_event(symbol, new_price, seq, quantity=large_qty)

    def generate_duplicate(self, symbol: str) -> tuple[MarketEvent, MarketEvent]:
        """Generate an event and a duplicate (same event_id, same data)."""
        state = self._states[symbol]
        new_price = self._next_price(state, spike=False)
        state.price = new_price
        seq = state.next_sequence()
        event = self._build_event(symbol, new_price, seq)
        # Duplicate preserves the same event_id.
        duplicate = event.model_copy(deep=False)
        return event, duplicate

    def generate_out_of_order(self, symbol: str) -> tuple[MarketEvent, MarketEvent]:
        """Generate two events where the second has a lower sequence number."""
        state = self._states[symbol]

        price_a = self._next_price(state, spike=False)
        state.price = price_a
        seq_a = state.next_sequence()
        event_a = self._build_event(symbol, price_a, seq_a)

        price_b = self._next_price(state, spike=False)
        state.price = price_b
        seq_b = state.next_sequence()
        event_b = self._build_event(symbol, price_b, seq_b)

        # Return in reversed order to simulate out-of-order delivery.
        return event_b, event_a

    def generate_malformed(self, symbol: str) -> str:
        """Return a malformed JSON string for *symbol*."""
        return self._build_malformed_payload(symbol)

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _next_price(self, state: SymbolState, *, spike: bool) -> Decimal:
        """Compute the next price using GBM step.

        Parameters
        ----------
        state:
            The symbol state (used for its current price).
        spike:
            If True, multiply the absolute return magnitude by
            ``_SPIKE_MULTIPLIER``.
        """
        volatility = self._config.volatility
        if spike:
            volatility = volatility * _SPIKE_MULTIPLIER

        log_return = self._rng.gauss(0.0, volatility)
        new_price = float(state.price) * math.exp(log_return)
        # Clamp to a minimum to avoid zero/negative prices.
        new_price = max(new_price, 0.01)
        # Round to 4 decimal places for realism.
        return Decimal(str(round(new_price, 4)))

    def _random_quantity(self) -> Decimal:
        """Generate a random quantity within the configured range."""
        lo = float(self._config.quantity_min)
        hi = float(self._config.quantity_max)
        # Use integer quantities for realism.
        return Decimal(str(self._rng.randint(int(lo), int(hi))))

    def _build_event(
        self,
        symbol: str,
        price: Decimal,
        provider_sequence: int,
        *,
        quantity: Decimal | None = None,
    ) -> MarketEvent:
        """Construct a canonical MarketEvent."""
        if quantity is None:
            quantity = self._random_quantity()
        now = datetime.now(UTC)
        return MarketEvent(
            event_id=str(uuid.uuid4()),
            symbol=symbol,
            exchange=self._config.exchange,
            event_type=EventType.TRADE,
            price=price,
            quantity=quantity,
            event_time=now,
            ingest_time=now,
            provider_sequence=provider_sequence,
            source=self._config.source,
            currency=self._config.currency,
        )

    def _build_malformed_payload(self, symbol: str) -> str:
        """Return a malformed payload for testing the DLQ path.

        Selects randomly from several known-bad scenarios.
        """
        scenario = self._rng.choice(
            [
                "null_symbol",
                "negative_price",
                "invalid_price_string",
                "missing_required_field",
            ]
        )

        payload: dict[str, Any]
        if scenario == "null_symbol":
            payload = {
                "schema_version": 1,
                "event_id": str(uuid.uuid4()),
                "symbol": None,
                "exchange": self._config.exchange,
                "event_type": "TRADE",
                "price": "100.00",
                "quantity": "50",
                "event_time": datetime.now(UTC).isoformat(),
                "ingest_time": datetime.now(UTC).isoformat(),
                "provider_sequence": 1,
                "source": self._config.source,
            }
        elif scenario == "negative_price":
            payload = {
                "schema_version": 1,
                "event_id": str(uuid.uuid4()),
                "symbol": symbol,
                "exchange": self._config.exchange,
                "event_type": "TRADE",
                "price": "-50",
                "quantity": "100",
                "event_time": datetime.now(UTC).isoformat(),
                "ingest_time": datetime.now(UTC).isoformat(),
                "provider_sequence": 1,
                "source": self._config.source,
            }
        elif scenario == "invalid_price_string":
            payload = {
                "schema_version": 1,
                "event_id": str(uuid.uuid4()),
                "symbol": symbol,
                "exchange": self._config.exchange,
                "event_type": "TRADE",
                "price": "INVALID",
                "quantity": "100",
                "event_time": datetime.now(UTC).isoformat(),
                "ingest_time": datetime.now(UTC).isoformat(),
                "provider_sequence": 1,
                "source": self._config.source,
            }
        else:  # missing_required_field
            payload = {
                "schema_version": 1,
                "event_id": str(uuid.uuid4()),
                "symbol": symbol,
                # "exchange" intentionally missing
                "event_type": "TRADE",
                "price": "100.00",
                "quantity": "50",
                "provider_sequence": 1,
                "source": self._config.source,
            }

        return json.dumps(payload)
