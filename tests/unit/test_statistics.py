"""Unit tests for the rolling statistical engine (Stage 7).

Calculations are checked against hand-computed values, independent of Kafka
and Redis.
"""

from __future__ import annotations

import math
from decimal import Decimal

import pytest

from services.stream_processor.statistics import (
    RollingStatistics,
    StatisticsEngine,
    log_return,
    mean_and_std,
    z_score,
)


class TestPrimitives:
    def test_log_return_known_value(self) -> None:
        assert log_return(Decimal("100"), Decimal("101")) == pytest.approx(math.log(1.01))

    def test_log_return_negative_move(self) -> None:
        assert log_return(100.0, 95.0) == pytest.approx(math.log(0.95))

    def test_log_return_is_additive(self) -> None:
        total = log_return(100, 110) + log_return(110, 121)
        assert total == pytest.approx(log_return(100, 121))

    @pytest.mark.parametrize("p0,p1", [(0, 1), (1, 0), (-1, 1)])
    def test_log_return_rejects_non_positive(self, p0: float, p1: float) -> None:
        with pytest.raises(ValueError):
            log_return(p0, p1)

    def test_mean_and_sample_std_known_values(self) -> None:
        mean, std = mean_and_std([1.0, 2.0, 3.0, 4.0])
        assert mean == pytest.approx(2.5)
        assert std == pytest.approx(math.sqrt(5.0 / 3.0))  # ddof=1

    def test_mean_and_std_requires_two_values(self) -> None:
        with pytest.raises(ValueError):
            mean_and_std([1.0])

    def test_std_of_constant_series_is_zero(self) -> None:
        _, std = mean_and_std([0.5] * 10)
        assert std == 0.0

    def test_z_score_known_value(self) -> None:
        assert z_score(7.0, 1.0, 2.0) == pytest.approx(3.0)

    def test_z_score_zero_std_is_undefined(self) -> None:
        assert z_score(1.0, 0.0, 0.0) is None


class TestRollingStatistics:
    def test_validation(self) -> None:
        with pytest.raises(ValueError):
            RollingStatistics(window_size=1)
        with pytest.raises(ValueError):
            RollingStatistics(window_size=10, min_observations=11)
        with pytest.raises(ValueError):
            RollingStatistics(window_size=10, min_observations=1)

    def test_first_event_has_no_return(self) -> None:
        rs = RollingStatistics(window_size=5, min_observations=2)
        snap = rs.update(Decimal("100"), Decimal("10"))
        assert snap.log_return is None
        assert snap.z_score is None
        assert snap.ready is False
        assert snap.rolling_volume == Decimal("10")

    def test_insufficient_observations_produce_no_z_score(self) -> None:
        rs = RollingStatistics(window_size=10, min_observations=5)
        prices = [100, 101, 100, 102, 101]  # 4 returns; 5th update scores against 3
        snaps = [rs.update(Decimal(p), Decimal("1")) for p in prices]
        assert all(s.z_score is None for s in snaps)
        assert all(s.ready is False for s in snaps)

    def test_z_score_uses_trailing_window_excluding_current(self) -> None:
        rs = RollingStatistics(window_size=10, min_observations=3)
        prices = [Decimal("100"), Decimal("101"), Decimal("100"), Decimal("101")]
        for p in prices:
            rs.update(p, Decimal("1"))
        trailing = [
            log_return(100, 101),
            log_return(101, 100),
            log_return(100, 101),
        ]
        snap = rs.update(Decimal("110"), Decimal("1"))
        mean, std = mean_and_std(trailing)
        expected = (log_return(101, 110) - mean) / std
        assert snap.ready is True
        assert snap.observations == 3
        assert snap.rolling_mean == pytest.approx(mean)
        assert snap.rolling_volatility == pytest.approx(std)
        assert snap.z_score == pytest.approx(expected)

    def test_sudden_price_movement_produces_large_z_score(self) -> None:
        rs = RollingStatistics(window_size=50, min_observations=20)
        price = 100.0
        for i in range(40):
            price *= 1.001 if i % 2 == 0 else 0.999
            rs.update(Decimal(str(round(price, 6))), Decimal("1"))
        snap = rs.update(Decimal(str(round(price * 1.05, 6))), Decimal("1"))
        assert snap.z_score is not None
        assert snap.z_score > 10

    def test_normal_returns_produce_small_z_scores(self) -> None:
        rs = RollingStatistics(window_size=50, min_observations=20)
        price = 100.0
        zs = []
        for i in range(200):
            price *= 1.001 if i % 2 == 0 else 0.999
            snap = rs.update(Decimal(str(round(price, 6))), Decimal("1"))
            if snap.z_score is not None:
                zs.append(abs(snap.z_score))
        assert zs
        assert max(zs) < 3.0

    def test_constant_prices_give_zero_std_and_no_z_score(self) -> None:
        rs = RollingStatistics(window_size=10, min_observations=3)
        snaps = [rs.update(Decimal("50"), Decimal("1")) for _ in range(10)]
        last = snaps[-1]
        assert last.rolling_volatility == 0.0
        assert last.z_score is None

    def test_window_is_bounded(self) -> None:
        rs = RollingStatistics(window_size=5, min_observations=2)
        for i in range(50):
            rs.update(Decimal(100 + i), Decimal("2"))
        assert rs.observations == 5
        snap = rs.update(Decimal("200"), Decimal("2"))
        assert snap.observations == 5
        assert snap.rolling_volume == Decimal("10")  # 5 most recent quantities

    def test_rolling_volume_evicts_oldest(self) -> None:
        rs = RollingStatistics(window_size=3, min_observations=2)
        vols = [Decimal("1"), Decimal("2"), Decimal("3"), Decimal("4")]
        last = None
        for v in vols:
            last = rs.update(Decimal("10"), v)
        assert last is not None
        assert last.rolling_volume == Decimal("9")


class TestStatisticsEngine:
    def test_symbols_are_independent(self) -> None:
        eng = StatisticsEngine(window_size=10, min_observations=2)
        eng.update("AAPL", Decimal("100"), Decimal("1"))
        eng.update("AAPL", Decimal("101"), Decimal("1"))
        snap = eng.update("MSFT", Decimal("300"), Decimal("1"))
        assert snap.log_return is None
        aapl = eng.get("AAPL")
        assert aapl is not None and aapl.observations == 1
        assert eng.get("NVDA") is None

    def test_invalid_configuration_fails_fast(self) -> None:
        with pytest.raises(ValueError):
            StatisticsEngine(window_size=5, min_observations=10)
