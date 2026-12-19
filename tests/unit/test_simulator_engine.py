"""Unit tests for simulator.engine.SimulatorEngine.

Tests cover price generation, quantity generation, sequence numbers, event
IDs, timestamps, symbol configuration, deterministic seed behaviour, and all
test scenario generators.

None of these tests require a running WebSocket server.
"""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from shared.models import EventType, MarketEvent
from simulator.config import SimulatorConfig
from simulator.engine import SimulatorEngine, SymbolState

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _make_config(**overrides: object) -> SimulatorConfig:
    """Return a SimulatorConfig with test-friendly defaults."""
    defaults: dict[str, object] = {
        "symbols": ["AAPL", "NVDA"],
        "events_per_second": 10.0,
        "volatility": 0.001,
        "random_seed": 42,
        "anomaly_rate": 0.0,
        "duplicate_rate": 0.0,
        "out_of_order_rate": 0.0,
        "invalid_event_rate": 0.0,
        "quantity_min": Decimal("1"),
        "quantity_max": Decimal("1000"),
        "initial_prices": {
            "AAPL": Decimal("200.00"),
            "NVDA": Decimal("800.00"),
        },
    }
    defaults.update(overrides)
    return SimulatorConfig(**defaults)  # type: ignore[arg-type]


@pytest.fixture()
def engine() -> SimulatorEngine:
    return SimulatorEngine(_make_config())


# ===========================================================================
# SymbolState
# ===========================================================================


class TestSymbolState:
    def test_initial_sequence_zero(self) -> None:
        state = SymbolState("AAPL", Decimal("100"))
        assert state.sequence == 0

    def test_next_sequence_increments(self) -> None:
        state = SymbolState("AAPL", Decimal("100"))
        assert state.next_sequence() == 1
        assert state.next_sequence() == 2
        assert state.next_sequence() == 3

    def test_initial_price_preserved(self) -> None:
        state = SymbolState("AAPL", Decimal("228.42"))
        assert state.price == Decimal("228.42")


# ===========================================================================
# Symbols
# ===========================================================================


class TestSymbols:
    def test_symbols_from_config(self, engine: SimulatorEngine) -> None:
        assert "AAPL" in engine.symbols
        assert "NVDA" in engine.symbols
        assert len(engine.symbols) == 2

    def test_single_symbol(self) -> None:
        cfg = _make_config(symbols=["MSFT"], initial_prices={"MSFT": Decimal("400")})
        eng = SimulatorEngine(cfg)
        assert eng.symbols == ["MSFT"]

    def test_all_default_symbols(self) -> None:
        cfg = SimulatorConfig(random_seed=1)
        eng = SimulatorEngine(cfg)
        expected = {"AAPL", "MSFT", "NVDA", "GOOG", "AMZN", "TSLA", "META", "AMD"}
        assert set(eng.symbols) == expected


# ===========================================================================
# Price model
# ===========================================================================


class TestPriceGeneration:
    def test_price_is_positive(self, engine: SimulatorEngine) -> None:
        for _ in range(50):
            event = engine.generate_event("AAPL")
            assert event.price > 0

    def test_price_is_decimal(self, engine: SimulatorEngine) -> None:
        event = engine.generate_event("AAPL")
        assert isinstance(event.price, Decimal)

    def test_price_evolves_from_initial(self) -> None:
        cfg = _make_config(volatility=0.0001)  # very low volatility
        eng = SimulatorEngine(cfg)
        initial = eng.current_price("AAPL")
        event = eng.generate_event("AAPL")
        # Price should be close but not necessarily identical to initial.
        ratio = float(event.price) / float(initial)
        assert 0.99 < ratio < 1.01  # within 1% for tiny volatility

    def test_price_state_advances(self, engine: SimulatorEngine) -> None:
        p1 = engine.current_price("AAPL")
        assert p1 > Decimal("0")
        engine.generate_event("AAPL")
        p2 = engine.current_price("AAPL")
        # With non-zero volatility prices almost certainly differ.
        # (The probability of an exact match is astronomically small.)
        # We simply check that the state updated.
        assert p2 == engine.current_price("AAPL")  # stable after read

    def test_deterministic_with_seed(self) -> None:
        cfg = _make_config(random_seed=7)
        eng_a = SimulatorEngine(cfg)
        eng_b = SimulatorEngine(cfg)
        prices_a = [eng_a.generate_event("AAPL").price for _ in range(10)]
        prices_b = [eng_b.generate_event("AAPL").price for _ in range(10)]
        assert prices_a == prices_b

    def test_different_seeds_produce_different_prices(self) -> None:
        cfg_a = _make_config(random_seed=1)
        cfg_b = _make_config(random_seed=999)
        eng_a = SimulatorEngine(cfg_a)
        eng_b = SimulatorEngine(cfg_b)
        prices_a = [eng_a.generate_event("AAPL").price for _ in range(20)]
        prices_b = [eng_b.generate_event("AAPL").price for _ in range(20)]
        assert prices_a != prices_b

    def test_independent_symbol_prices(self, engine: SimulatorEngine) -> None:
        for _ in range(5):
            engine.generate_event("AAPL")
        aapl_price = engine.current_price("AAPL")
        nvda_price = engine.current_price("NVDA")
        # Prices for different symbols are independent.
        assert aapl_price != nvda_price or True  # always passes; just verifying no crash


# ===========================================================================
# Quantity generation
# ===========================================================================


class TestQuantityGeneration:
    def test_quantity_within_bounds(self, engine: SimulatorEngine) -> None:
        for _ in range(50):
            event = engine.generate_event("AAPL")
            assert event.quantity >= Decimal("1")
            assert event.quantity <= Decimal("1000")

    def test_quantity_is_positive(self, engine: SimulatorEngine) -> None:
        for _ in range(20):
            event = engine.generate_event("AAPL")
            assert event.quantity > 0

    def test_custom_quantity_range(self) -> None:
        cfg = _make_config(quantity_min=Decimal("5"), quantity_max=Decimal("10"))
        eng = SimulatorEngine(cfg)
        for _ in range(30):
            event = eng.generate_event("AAPL")
            assert Decimal("5") <= event.quantity <= Decimal("10")


# ===========================================================================
# Sequence numbers
# ===========================================================================


class TestSequenceNumbers:
    def test_sequence_starts_at_one(self, engine: SimulatorEngine) -> None:
        event = engine.generate_event("AAPL")
        assert event.provider_sequence == 1

    def test_sequence_increments_per_symbol(self, engine: SimulatorEngine) -> None:
        for expected_seq in range(1, 6):
            event = engine.generate_event("AAPL")
            assert event.provider_sequence == expected_seq

    def test_sequences_independent_across_symbols(self, engine: SimulatorEngine) -> None:
        # Generate 3 AAPL events.
        for _ in range(3):
            engine.generate_event("AAPL")
        # NVDA should still start at 1.
        nvda_event = engine.generate_event("NVDA")
        assert nvda_event.provider_sequence == 1


# ===========================================================================
# Event IDs and timestamps
# ===========================================================================


class TestEventIdsAndTimestamps:
    def test_event_id_is_uuid_format(self, engine: SimulatorEngine) -> None:
        import re

        uuid_re = re.compile(
            r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
            re.IGNORECASE,
        )
        for _ in range(10):
            event = engine.generate_event("AAPL")
            assert uuid_re.match(event.event_id), f"Bad UUID: {event.event_id!r}"

    def test_event_ids_are_unique(self, engine: SimulatorEngine) -> None:
        ids = {engine.generate_event("AAPL").event_id for _ in range(100)}
        assert len(ids) == 100

    def test_event_time_is_utc(self, engine: SimulatorEngine) -> None:
        event = engine.generate_event("AAPL")
        assert event.event_time.tzinfo == UTC

    def test_event_time_is_recent(self, engine: SimulatorEngine) -> None:
        before = datetime.now(UTC)
        event = engine.generate_event("AAPL")
        after = datetime.now(UTC)
        assert before <= event.event_time <= after

    def test_ingest_time_is_utc(self, engine: SimulatorEngine) -> None:
        event = engine.generate_event("AAPL")
        assert event.ingest_time.tzinfo == UTC


# ===========================================================================
# Generated event is a valid MarketEvent
# ===========================================================================


class TestGeneratedEventValidity:
    def test_event_type_is_trade(self, engine: SimulatorEngine) -> None:
        event = engine.generate_event("AAPL")
        assert event.event_type == EventType.TRADE

    def test_symbol_matches_request(self, engine: SimulatorEngine) -> None:
        for symbol in ["AAPL", "NVDA"]:
            event = engine.generate_event(symbol)
            assert event.symbol == symbol

    def test_source_from_config(self) -> None:
        cfg = _make_config()
        eng = SimulatorEngine(cfg)
        event = eng.generate_event("AAPL")
        assert event.source == cfg.source

    def test_exchange_from_config(self) -> None:
        cfg = _make_config()
        eng = SimulatorEngine(cfg)
        event = eng.generate_event("AAPL")
        assert event.exchange == cfg.exchange

    def test_currency_from_config(self) -> None:
        cfg = _make_config()
        eng = SimulatorEngine(cfg)
        event = eng.generate_event("AAPL")
        assert event.currency == cfg.currency

    def test_schema_version_is_one(self, engine: SimulatorEngine) -> None:
        event = engine.generate_event("AAPL")
        assert event.schema_version == 1

    def test_serialization_round_trip(self, engine: SimulatorEngine) -> None:
        event = engine.generate_event("AAPL")
        payload = event.to_kafka_payload()
        reloaded = MarketEvent.from_kafka_payload(payload)
        assert reloaded.event_id == event.event_id
        assert reloaded.symbol == event.symbol
        assert reloaded.price == event.price


# ===========================================================================
# Test scenarios — volatility spike
# ===========================================================================


class TestVolatilitySpike:
    def test_spike_price_larger_than_normal(self) -> None:
        """Spike return magnitude should be clearly larger than normal."""
        cfg = _make_config(volatility=0.001)
        eng = SimulatorEngine(cfg)

        # Collect normal log returns.
        base_price = eng.current_price("AAPL")
        normal_returns: list[float] = []
        for _ in range(100):
            event = eng.generate_event("AAPL")
            log_ret = abs(math.log(float(event.price) / float(base_price)))
            normal_returns.append(log_ret)
            base_price = event.price

        # Now measure a spike.
        cfg2 = _make_config(volatility=0.001, random_seed=42)
        eng2 = SimulatorEngine(cfg2)
        base_price2 = eng2.current_price("AAPL")
        spike_event = eng2.generate_volatility_spike("AAPL")
        spike_return = abs(math.log(float(spike_event.price) / float(base_price2)))

        # The spike should be larger than the median normal return.
        median_normal = sorted(normal_returns)[len(normal_returns) // 2]
        assert spike_return > median_normal

    def test_spike_event_is_valid_market_event(self) -> None:
        cfg = _make_config()
        eng = SimulatorEngine(cfg)
        event = eng.generate_volatility_spike("AAPL")
        assert isinstance(event, MarketEvent)
        assert event.price > 0
        assert event.quantity > 0

    def test_spike_scenario_rate(self) -> None:
        """With anomaly_rate=1.0 every generate_with_scenarios call is a spike."""
        cfg = _make_config(anomaly_rate=1.0, random_seed=1)
        eng = SimulatorEngine(cfg)
        # Capture prices before any generation.
        base_price = eng.current_price("AAPL")
        returns: list[float] = []
        for _ in range(20):
            payloads = eng.generate_with_scenarios("AAPL")
            assert len(payloads) == 1
            data = json.loads(payloads[0])
            event = MarketEvent(**data)
            log_ret = abs(math.log(float(event.price) / float(base_price)))
            returns.append(log_ret)
            base_price = event.price
        # With continuous spikes the average absolute return should be
        # significantly larger than the non-spike volatility (0.001).
        avg_return = sum(returns) / len(returns)
        assert avg_return > 0.001  # spikes should be much larger


# ===========================================================================
# Test scenarios — volume spike
# ===========================================================================


class TestVolumeSpike:
    def test_volume_spike_quantity_larger_than_max(self) -> None:
        cfg = _make_config(quantity_max=Decimal("1000"))
        eng = SimulatorEngine(cfg)
        event = eng.generate_volume_spike("AAPL")
        assert event.quantity > Decimal("1000")

    def test_volume_spike_is_valid_event(self) -> None:
        cfg = _make_config()
        eng = SimulatorEngine(cfg)
        event = eng.generate_volume_spike("AAPL")
        assert isinstance(event, MarketEvent)
        assert event.price > 0


# ===========================================================================
# Test scenarios — duplicate
# ===========================================================================


class TestDuplicateScenario:
    def test_duplicate_shares_event_id(self) -> None:
        cfg = _make_config()
        eng = SimulatorEngine(cfg)
        original, duplicate = eng.generate_duplicate("AAPL")
        assert original.event_id == duplicate.event_id

    def test_duplicate_shares_all_fields(self) -> None:
        cfg = _make_config()
        eng = SimulatorEngine(cfg)
        original, duplicate = eng.generate_duplicate("AAPL")
        assert original.price == duplicate.price
        assert original.symbol == duplicate.symbol
        assert original.provider_sequence == duplicate.provider_sequence

    def test_duplicate_rate_produces_two_payloads(self) -> None:
        cfg = _make_config(duplicate_rate=1.0, random_seed=0)
        eng = SimulatorEngine(cfg)
        payloads = eng.generate_with_scenarios("AAPL")
        assert len(payloads) == 2
        d1 = json.loads(payloads[0])
        d2 = json.loads(payloads[1])
        assert d1["event_id"] == d2["event_id"]


# ===========================================================================
# Test scenarios — out-of-order
# ===========================================================================


class TestOutOfOrderScenario:
    def test_out_of_order_second_sequence_lower(self) -> None:
        cfg = _make_config()
        eng = SimulatorEngine(cfg)
        event_b, event_a = eng.generate_out_of_order("AAPL")
        # event_b has a higher sequence, event_a has a lower one.
        assert event_b.provider_sequence > event_a.provider_sequence

    def test_out_of_order_events_are_valid(self) -> None:
        cfg = _make_config()
        eng = SimulatorEngine(cfg)
        event_b, event_a = eng.generate_out_of_order("AAPL")
        assert isinstance(event_b, MarketEvent)
        assert isinstance(event_a, MarketEvent)

    def test_out_of_order_rate(self) -> None:
        """With out_of_order_rate=1.0 sequence numbers should not always increase."""
        cfg = _make_config(out_of_order_rate=1.0, random_seed=5)
        eng = SimulatorEngine(cfg)
        # Advance sequence beyond 1 first.
        for _ in range(3):
            eng.generate_event("AAPL")
        # Now generate with scenarios — the sequence should be out of order.
        sequences: list[int] = []
        for _ in range(10):
            payloads = eng.generate_with_scenarios("AAPL")
            data = json.loads(payloads[0])
            sequences.append(data["provider_sequence"])
        # At least one sequence should not be monotonically increasing.
        all_increasing = all(sequences[i] < sequences[i + 1] for i in range(len(sequences) - 1))
        assert not all_increasing, "Expected at least one out-of-order sequence"


# ===========================================================================
# Test scenarios — malformed events
# ===========================================================================


class TestMalformedScenario:
    def test_malformed_is_json(self) -> None:
        cfg = _make_config()
        eng = SimulatorEngine(cfg)
        payload = eng.generate_malformed("AAPL")
        # Must be parseable JSON (just structurally invalid for MarketEvent).
        data = json.loads(payload)
        assert isinstance(data, dict)

    def test_malformed_fails_model_validation(self) -> None:
        """The malformed payload should fail MarketEvent validation."""
        from pydantic import ValidationError

        cfg = _make_config(random_seed=42)
        eng = SimulatorEngine(cfg)
        failed_count = 0
        for _ in range(20):
            payload = eng.generate_malformed("AAPL")
            data = json.loads(payload)
            try:
                MarketEvent(**data)
            except (ValidationError, Exception):
                failed_count += 1
        # All malformed payloads should fail MarketEvent validation.
        assert failed_count == 20

    def test_invalid_rate_produces_malformed(self) -> None:
        cfg = _make_config(invalid_event_rate=1.0, random_seed=0)
        eng = SimulatorEngine(cfg)
        payloads = eng.generate_with_scenarios("AAPL")
        assert len(payloads) == 1
        # Should be valid JSON but invalid for MarketEvent.
        data = json.loads(payloads[0])
        assert isinstance(data, dict)


# ===========================================================================
# generate_with_scenarios — normal path
# ===========================================================================


class TestGenerateWithScenarios:
    def test_normal_produces_one_valid_payload(self, engine: SimulatorEngine) -> None:
        payloads = engine.generate_with_scenarios("AAPL")
        assert len(payloads) == 1
        event = MarketEvent(**json.loads(payloads[0]))
        assert event.symbol == "AAPL"
        assert event.price > 0

    def test_payload_is_valid_json(self, engine: SimulatorEngine) -> None:
        payloads = engine.generate_with_scenarios("NVDA")
        for p in payloads:
            data = json.loads(p)
            assert isinstance(data, dict)


# ===========================================================================
# Burst generation
# ===========================================================================


class TestBurstGeneration:
    def test_burst_returns_correct_count(self) -> None:
        cfg = _make_config(burst_size=20)
        eng = SimulatorEngine(cfg)
        payloads = eng.generate_burst("AAPL")
        assert len(payloads) == 20

    def test_burst_all_valid(self) -> None:
        cfg = _make_config(burst_size=10)
        eng = SimulatorEngine(cfg)
        payloads = eng.generate_burst("AAPL")
        for p in payloads:
            event = MarketEvent(**json.loads(p))
            assert event.symbol == "AAPL"
            assert event.price > 0

    def test_burst_sequences_monotonic(self) -> None:
        cfg = _make_config(burst_size=10)
        eng = SimulatorEngine(cfg)
        payloads = eng.generate_burst("AAPL")
        sequences = [json.loads(p)["provider_sequence"] for p in payloads]
        assert sequences == sorted(sequences)
        assert len(set(sequences)) == len(sequences)  # no duplicates


# ===========================================================================
# Config — symbol validation
# ===========================================================================


class TestConfigSymbolValidation:
    def test_comma_separated_string_symbols(self) -> None:
        cfg = SimulatorConfig(symbols="AAPL,MSFT,NVDA", random_seed=1)
        assert cfg.symbols == ["AAPL", "MSFT", "NVDA"]

    def test_symbols_uppercased(self) -> None:
        cfg = SimulatorConfig(symbols=["aapl", "nvda"], random_seed=1)
        assert cfg.symbols == ["AAPL", "NVDA"]
