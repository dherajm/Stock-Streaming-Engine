"""Redis repository for the platform's materialized views.

This is the single place that knows the Redis key layout (docs/event-schema.md
§31–§36, ADR-017, ADR-019). The Stream Processor writes through it and the API
reads through it; no other module issues Redis commands directly.

Key layout::

    market:{symbol}   Hash    latest accepted market state      (MarketState)
    metrics:{symbol}  Hash    latest rolling statistics          (MetricsState)
    signal:{symbol}   String  latest SignalEvent as JSON         (SignalEvent)
    signals:recent    List    newest-first SignalEvent JSON, capped

Redis is a materialized view, never the source of truth: everything here can be
rebuilt by replaying ``market.ticks`` through the Stream Processor.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Sequence
from typing import Any, cast

import redis.asyncio as aioredis
from redis.asyncio.connection import ConnectionPool
from redis.exceptions import RedisError

from shared.models import MarketState, MetricsState, SignalEvent

logger = logging.getLogger(__name__)

MARKET_NS = "market"
METRICS_NS = "metrics"
SIGNAL_NS = "signal"
RECENT_SIGNALS_KEY = "signals:recent"


class RedisStateRepository:
    """Async repository for materialized market, metrics and signal state."""

    def __init__(
        self,
        redis_url: str = "redis://localhost:6379/0",
        max_connections: int = 10,
        key_prefix: str = MARKET_NS,
        recent_signals_limit: int = 100,
        socket_timeout: float = 2.0,
    ) -> None:
        self._redis_url = redis_url
        self._max_connections = max_connections
        self._key_prefix = key_prefix
        self._recent_signals_limit = recent_signals_limit
        self._socket_timeout = socket_timeout
        self._pool: ConnectionPool | None = None
        self._client: aioredis.Redis | None = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    @property
    def is_connected(self) -> bool:
        """Return True if the Redis client is initialized."""
        return self._client is not None

    def _make_key(self, symbol: str) -> str:
        return f"{self._key_prefix}:{symbol.upper()}"

    @staticmethod
    def metrics_key(symbol: str) -> str:
        return f"{METRICS_NS}:{symbol.upper()}"

    @staticmethod
    def signal_key(symbol: str) -> str:
        return f"{SIGNAL_NS}:{symbol.upper()}"

    async def connect(self) -> None:
        """Create the connection pool. A failed initial ping is logged, not fatal."""
        if self._client is not None:
            return
        logger.info(
            "Connecting to Redis at %s (max_connections=%d)",
            self._redis_url,
            self._max_connections,
        )
        self._pool = ConnectionPool.from_url(
            self._redis_url,
            max_connections=self._max_connections,
            decode_responses=True,
            socket_timeout=self._socket_timeout,
            socket_connect_timeout=self._socket_timeout,
        )
        self._client = aioredis.Redis(connection_pool=self._pool)
        try:
            await self._client.ping()
            logger.info("Connected to Redis.")
        except (RedisError, OSError) as exc:
            logger.warning("Initial Redis ping failed (operations will retry): %s", exc)

    async def close(self) -> None:
        """Close the client and its pool."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None
        if self._pool is not None:
            await self._pool.disconnect()
            self._pool = None
        logger.info("Redis client closed.")

    def _ensure_client(self) -> aioredis.Redis:
        if self._client is None:
            raise RuntimeError("Redis client is not connected. Call connect() first.")
        return self._client

    async def ping(self) -> bool:
        """Return True if Redis answers PING."""
        try:
            return bool(await self._ensure_client().ping())
        except (RedisError, OSError, RuntimeError) as exc:
            logger.debug("Redis ping error: %s", exc)
            return False

    # ------------------------------------------------------------------
    # market:{symbol}
    # ------------------------------------------------------------------

    async def set_market_state(self, state: MarketState) -> None:
        """Materialize the latest accepted market state as a Hash."""
        client = self._ensure_client()
        await cast(
            Awaitable[int],
            client.hset(self._make_key(state.symbol), mapping=state.to_redis_dict()),
        )

    async def get_market_state(self, symbol: str) -> MarketState | None:
        client = self._ensure_client()
        data = await cast(Awaitable[dict[Any, Any]], client.hgetall(self._make_key(symbol)))
        if not data:
            return None
        return MarketState.from_redis_dict(data)

    async def get_multiple_market_states(self, symbols: list[str]) -> dict[str, MarketState | None]:
        """Fetch several market states in one pipelined round trip."""
        if not symbols:
            return {}
        client = self._ensure_client()
        pipe = client.pipeline()
        for sym in symbols:
            pipe.hgetall(self._make_key(sym))
        raw_results: list[dict[str, Any]] = await pipe.execute()

        results: dict[str, MarketState | None] = {}
        for sym, data in zip(symbols, raw_results, strict=True):
            if not data:
                results[sym.upper()] = None
                continue
            try:
                results[sym.upper()] = MarketState.from_redis_dict(data)
            except (ValueError, KeyError) as exc:
                logger.warning("Corrupt Redis market state for %s: %s", sym, exc)
                results[sym.upper()] = None
        return results

    async def list_symbols(self) -> list[str]:
        """Return all symbols that have materialized market state, sorted."""
        client = self._ensure_client()
        prefix = f"{self._key_prefix}:"
        symbols = [k[len(prefix) :] async for k in client.scan_iter(match=f"{prefix}*")]
        return sorted(symbols)

    async def delete_market_state(self, symbol: str) -> bool:
        client = self._ensure_client()
        return int(await client.delete(self._make_key(symbol))) > 0

    async def clear_all_market_states(self) -> int:
        """Delete all market:* keys."""
        return await self._delete_pattern(f"{self._key_prefix}:*")

    # ------------------------------------------------------------------
    # metrics:{symbol}
    # ------------------------------------------------------------------

    async def set_metrics_state(self, state: MetricsState) -> None:
        client = self._ensure_client()
        await cast(
            Awaitable[int],
            client.hset(self.metrics_key(state.symbol), mapping=state.to_redis_dict()),
        )

    async def get_metrics_state(self, symbol: str) -> MetricsState | None:
        client = self._ensure_client()
        data = await cast(Awaitable[dict[Any, Any]], client.hgetall(self.metrics_key(symbol)))
        if not data:
            return None
        return MetricsState.from_redis_dict(data)

    async def get_multiple_metrics_states(
        self, symbols: list[str]
    ) -> dict[str, MetricsState | None]:
        if not symbols:
            return {}
        client = self._ensure_client()
        pipe = client.pipeline()
        for sym in symbols:
            pipe.hgetall(self.metrics_key(sym))
        raw_results: list[dict[str, Any]] = await pipe.execute()
        results: dict[str, MetricsState | None] = {}
        for sym, data in zip(symbols, raw_results, strict=True):
            results[sym.upper()] = MetricsState.from_redis_dict(data) if data else None
        return results

    # ------------------------------------------------------------------
    # signal:{symbol} and signals:recent
    # ------------------------------------------------------------------

    async def set_signal(self, signal: SignalEvent) -> None:
        """Store the latest signal for its symbol and prepend it to the recent list."""
        client = self._ensure_client()
        payload = signal.to_kafka_payload().decode("utf-8")
        pipe = client.pipeline(transaction=False)
        pipe.set(self.signal_key(signal.symbol), payload)
        pipe.lpush(RECENT_SIGNALS_KEY, payload)
        pipe.ltrim(RECENT_SIGNALS_KEY, 0, self._recent_signals_limit - 1)
        await pipe.execute()

    async def get_signal(self, symbol: str) -> SignalEvent | None:
        client = self._ensure_client()
        data = await client.get(self.signal_key(symbol))
        if not data:
            return None
        return SignalEvent.model_validate_json(data)

    async def get_recent_signals(self, limit: int = 50) -> list[SignalEvent]:
        client = self._ensure_client()
        raw = await cast(
            Awaitable[list[str]], client.lrange(RECENT_SIGNALS_KEY, 0, max(0, limit - 1))
        )
        return [SignalEvent.model_validate_json(item) for item in raw]

    # ------------------------------------------------------------------
    # Batched writes (one round trip per processed Kafka batch, ADR-021)
    # ------------------------------------------------------------------

    async def write_batch(
        self,
        market_states: Sequence[MarketState] = (),
        metrics_states: Sequence[MetricsState] = (),
        signals: Sequence[SignalEvent] = (),
    ) -> None:
        """Write many materialized updates in a single non-transactional pipeline."""
        if not market_states and not metrics_states and not signals:
            return
        client = self._ensure_client()
        pipe = client.pipeline(transaction=False)
        for m in market_states:
            pipe.hset(self._make_key(m.symbol), mapping=m.to_redis_dict())
        for s in metrics_states:
            pipe.hset(self.metrics_key(s.symbol), mapping=s.to_redis_dict())
        for sig in signals:
            payload = sig.to_kafka_payload().decode("utf-8")
            pipe.set(self.signal_key(sig.symbol), payload)
            pipe.lpush(RECENT_SIGNALS_KEY, payload)
        if signals:
            pipe.ltrim(RECENT_SIGNALS_KEY, 0, self._recent_signals_limit - 1)
        await pipe.execute()

    # ------------------------------------------------------------------
    # Maintenance
    # ------------------------------------------------------------------

    async def clear_all(self) -> int:
        """Delete every materialized key (market, metrics, signal, recent list)."""
        total = 0
        for pattern in (f"{self._key_prefix}:*", f"{METRICS_NS}:*", f"{SIGNAL_NS}:*"):
            total += await self._delete_pattern(pattern)
        total += int(await self._ensure_client().delete(RECENT_SIGNALS_KEY))
        return total

    async def _delete_pattern(self, pattern: str) -> int:
        client = self._ensure_client()
        keys = [k async for k in client.scan_iter(match=pattern)]
        if not keys:
            return 0
        return int(await client.delete(*keys))


# Backwards-compatible name used by Stage 6 code and tests.
RedisMarketStateRepository = RedisStateRepository
