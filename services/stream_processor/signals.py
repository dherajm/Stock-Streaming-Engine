"""Volatility signal generation (Stage 8).

Rule (docs/event-schema.md §18, ADR-007)::

    abs(z_score) >= threshold      (default 3.0)

A signal is only produced once the rolling statistics are ``ready`` (enough
trailing observations) and the z-score is defined.
"""

from __future__ import annotations

from datetime import UTC, datetime

from services.stream_processor.statistics import StatsSnapshot
from shared.models import MarketEvent, SignalEvent, SignalType

MODEL_VERSION = "volatility-v1"


class SignalGenerator:
    """Turns statistics snapshots into VOLATILITY_SPIKE SignalEvents."""

    def __init__(self, threshold: float = 3.0, model_version: str = MODEL_VERSION) -> None:
        if threshold <= 0:
            raise ValueError("threshold must be positive")
        self._threshold = threshold
        self._model_version = model_version

    @property
    def threshold(self) -> float:
        return self._threshold

    def evaluate(self, event: MarketEvent, stats: StatsSnapshot) -> SignalEvent | None:
        """Return a SignalEvent if the event's return breaches the threshold."""
        if (
            not stats.ready
            or stats.z_score is None
            or stats.log_return is None
            or stats.rolling_mean is None
            or stats.rolling_volatility is None
        ):
            return None
        if abs(stats.z_score) < self._threshold:
            return None
        return SignalEvent(
            event_id=event.event_id,
            symbol=event.symbol,
            signal_type=SignalType.VOLATILITY_SPIKE,
            price=event.price,
            log_return=stats.log_return,
            rolling_mean=stats.rolling_mean,
            rolling_volatility=stats.rolling_volatility,
            z_score=stats.z_score,
            event_time=event.event_time,
            generated_at=datetime.now(UTC),
            model_version=self._model_version,
        )
