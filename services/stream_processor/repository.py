"""Re-export of the shared Redis repository (kept for backwards compatibility).

The repository lives in :mod:`shared.repository` so the API can read the same
materialized views without importing Stream Processor internals.
"""

from shared.repository import RedisMarketStateRepository, RedisStateRepository

__all__ = ["RedisMarketStateRepository", "RedisStateRepository"]
