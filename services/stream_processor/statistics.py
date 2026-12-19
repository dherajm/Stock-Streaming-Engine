"""Rolling statistical engine for volatility anomaly detection (Stage 7).

Model (ADR-006, ADR-018)::

    r_t      = ln(P_t / P_{t-1})                         log return
    mean_t   = mean(r_{t-N} .. r_{t-1})                  trailing window, excludes r_t
    sigma_t  = sample_std(r_{t-N} .. r_{t-1})            ddof = 1
    z_t      = (r_t - mean_t) / sigma_t

The latest return is scored against the *trailing* window that precedes it, so
a spike cannot dampen its own z-score. ``z_t`` is ``None`` until at least
``min_observations`` trailing returns exist, and when ``sigma_t`` is zero
(e.g. constant prices) because the standardized value is undefined.

The module is pure: no Kafka, Redis or I/O, which keeps it deterministic and
independently testable.
"""

from __future__ import annotations

import math
from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal


def log_return(previous_price: Decimal | float, price: Decimal | float) -> float:
    """Return ln(price / previous_price). Both prices must be positive."""
    p0 = float(previous_price)
    p1 = float(price)
    if p0 <= 0 or p1 <= 0:
        raise ValueError("Prices must be positive to compute a log return.")
    return math.log(p1 / p0)


def mean_and_std(values: Iterable[float]) -> tuple[float, float]:
    """Return (mean, sample standard deviation with ddof=1).

    Requires at least two values. Uses a two-pass algorithm for numerical
    stability on small, nearly-equal returns.
    """
    data = list(values)
    n = len(data)
    if n < 2:
        raise ValueError("At least two values are required for a sample standard deviation.")
    mean = math.fsum(data) / n
    variance = math.fsum((x - mean) ** 2 for x in data) / (n - 1)
    return mean, math.sqrt(max(variance, 0.0))


def z_score(value: float, mean: float, std: float) -> float | None:
    """Return (value - mean) / std, or None when std is zero."""
    if std <= 0.0 or not math.isfinite(std):
        return None
    return (value - mean) / std


@dataclass(frozen=True)
class StatsSnapshot:
    """Result of feeding one accepted trade into the rolling statistics."""

    log_return: float | None
    rolling_mean: float | None
    rolling_volatility: float | None
    z_score: float | None
    observations: int
    rolling_volume: Decimal
    ready: bool


class RollingStatistics:
    """Per-symbol rolling log-return statistics over a fixed-size window."""

    def __init__(self, window_size: int = 100, min_observations: int = 30) -> None:
        if window_size < 2:
            raise ValueError("window_size must be at least 2")
        if not 2 <= min_observations <= window_size:
            raise ValueError("min_observations must be between 2 and window_size")
        self._window_size = window_size
        self._min_observations = min_observations
        self._returns: deque[float] = deque(maxlen=window_size)
        self._volumes: deque[Decimal] = deque(maxlen=window_size)
        self._rolling_volume = Decimal("0")
        self._last_price: Decimal | None = None

    @property
    def window_size(self) -> int:
        return self._window_size

    @property
    def observations(self) -> int:
        return len(self._returns)

    def update(self, price: Decimal, quantity: Decimal) -> StatsSnapshot:
        """Ingest one accepted trade and return the statistics for it.

        All computation happens before any state is mutated, so an exception
        leaves the window untouched and the update can be safely retried.
        """
        if self._last_price is None:
            self._push_volume(quantity)
            self._last_price = price
            return StatsSnapshot(None, None, None, None, 0, self._rolling_volume, False)

        r = log_return(self._last_price, price)
        mean: float | None = None
        std: float | None = None
        z: float | None = None
        n = len(self._returns)
        if n >= 2:
            mean, std = mean_and_std(self._returns)
            if n >= self._min_observations:
                z = z_score(r, mean, std)

        # Commit.
        self._push_volume(quantity)
        self._last_price = price
        self._returns.append(r)
        return StatsSnapshot(r, mean, std, z, n, self._rolling_volume, n >= self._min_observations)

    def _push_volume(self, quantity: Decimal) -> None:
        if len(self._volumes) == self._volumes.maxlen:
            self._rolling_volume -= self._volumes[0]
        self._volumes.append(quantity)
        self._rolling_volume += quantity


class StatisticsEngine:
    """Holds independent RollingStatistics per symbol."""

    def __init__(self, window_size: int = 100, min_observations: int = 30) -> None:
        # Validate eagerly so misconfiguration fails at startup.
        RollingStatistics(window_size, min_observations)
        self._window_size = window_size
        self._min_observations = min_observations
        self._per_symbol: dict[str, RollingStatistics] = {}

    @property
    def window_size(self) -> int:
        return self._window_size

    def update(self, symbol: str, price: Decimal, quantity: Decimal) -> StatsSnapshot:
        stats = self._per_symbol.get(symbol)
        if stats is None:
            stats = RollingStatistics(self._window_size, self._min_observations)
            self._per_symbol[symbol] = stats
        return stats.update(price, quantity)

    def get(self, symbol: str) -> RollingStatistics | None:
        return self._per_symbol.get(symbol)
