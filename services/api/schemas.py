"""Client-facing response and message schemas (docs/event-schema.md §27-§30).

These are presentation models, deliberately decoupled from the canonical
Kafka contracts. Numbers are JSON numbers for client convenience; the exact
decimal strings remain available in Redis and Kafka.
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from shared.models import MarketState, MetricsState, SignalEvent

SYMBOL_RE = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,15}$")


def normalize_symbol(raw: str) -> str | None:
    """Return the canonical uppercase symbol, or None if the format is invalid."""
    s = raw.strip().upper()
    return s if SYMBOL_RE.match(s) else None


def _iso(dt: datetime) -> str:
    return dt.isoformat().replace("+00:00", "Z")


class MarketSnapshot(BaseModel):
    symbol: str
    price: float
    quantity: float
    change_pct: float | None
    event_time: str
    updated_at: str
    volatility: float | None = None
    z_score: float | None = None
    rolling_volume: float | None = None

    @classmethod
    def build(cls, m: MarketState, metrics: MetricsState | None) -> MarketSnapshot:
        return cls(
            symbol=m.symbol,
            price=float(m.price),
            quantity=float(m.quantity),
            change_pct=float(m.change_pct) if m.change_pct is not None else None,
            event_time=_iso(m.event_time),
            updated_at=_iso(m.updated_at),
            volatility=metrics.volatility if metrics else None,
            z_score=metrics.z_score if metrics else None,
            rolling_volume=float(metrics.rolling_volume) if metrics else None,
        )


class MarketList(BaseModel):
    count: int
    items: list[MarketSnapshot]


class MetricsResponse(BaseModel):
    symbol: str
    log_return: float | None
    rolling_mean: float | None
    volatility: float | None
    z_score: float | None
    rolling_volume: float
    observations: int
    window_size: int
    updated_at: str

    @classmethod
    def build(cls, m: MetricsState) -> MetricsResponse:
        return cls(
            symbol=m.symbol,
            log_return=m.log_return,
            rolling_mean=m.rolling_mean,
            volatility=m.volatility,
            z_score=m.z_score,
            rolling_volume=float(m.rolling_volume),
            observations=m.observations,
            window_size=m.window_size,
            updated_at=_iso(m.updated_at),
        )


class SignalResponse(BaseModel):
    signal_id: str
    event_id: str
    symbol: str
    signal_type: str
    price: float
    log_return: float = Field(serialization_alias="return")
    rolling_mean: float
    rolling_volatility: float
    z_score: float
    event_time: str
    generated_at: str
    model_version: str

    @classmethod
    def build(cls, s: SignalEvent) -> SignalResponse:
        return cls(
            signal_id=s.signal_id,
            event_id=s.event_id,
            symbol=s.symbol,
            signal_type=s.signal_type.value,
            price=float(s.price),
            log_return=s.log_return,
            rolling_mean=s.rolling_mean,
            rolling_volatility=s.rolling_volatility,
            z_score=s.z_score,
            event_time=_iso(s.event_time),
            generated_at=_iso(s.generated_at),
            model_version=s.model_version,
        )


class SignalList(BaseModel):
    count: int
    items: list[SignalResponse]


class HealthResponse(BaseModel):
    status: Literal["ok"]


class ReadyResponse(BaseModel):
    status: Literal["ready", "not_ready"]
    redis: bool
    signals_consumer: bool | None


class SystemStatus(BaseModel):
    redis: bool
    signals_consumer: bool | None
    websocket_clients: int
    symbols: int
    last_market_update: str | None


# --- WebSocket server -> client messages -----------------------------------


def market_update_message(snap: MarketSnapshot) -> dict[str, object]:
    return {"type": "market_update", **snap.model_dump()}


def signal_message(s: SignalEvent) -> dict[str, object]:
    return {
        "type": "signal",
        "signal_id": s.signal_id,
        "symbol": s.symbol,
        "signal_type": s.signal_type.value,
        "price": float(s.price),
        "z_score": s.z_score,
        "return": s.log_return,
        "rolling_volatility": s.rolling_volatility,
        "event_time": _iso(s.event_time),
        "generated_at": _iso(s.generated_at),
    }


def error_message(code: str, message: str) -> dict[str, object]:
    return {"type": "error", "code": code, "message": message}
