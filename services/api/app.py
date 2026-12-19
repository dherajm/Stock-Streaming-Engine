"""FastAPI application: REST snapshots + ``/ws/market`` live updates.

The API is a read-only window onto the Redis materialized view (Stage 11) plus
a live push channel (Stage 12). It never computes statistics and never talks to
the Stream Processor's consumer group.
"""

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from prometheus_client import make_asgi_app
from redis.exceptions import RedisError
from starlette.websockets import WebSocket, WebSocketDisconnect

from services.api import metrics as prom
from services.api.config import ApiConfig
from services.api.hub import MarketHub
from services.api.schemas import (
    HealthResponse,
    MarketList,
    MarketSnapshot,
    MetricsResponse,
    ReadyResponse,
    SignalList,
    SignalResponse,
    SystemStatus,
    normalize_symbol,
)
from services.api.signals_consumer import SignalsConsumer
from shared.repository import RedisStateRepository

logger = logging.getLogger(__name__)


class StateUnavailable(Exception):
    """Raised when the Redis materialized view cannot be read."""


def create_app(
    config: ApiConfig | None = None, repo: RedisStateRepository | None = None
) -> FastAPI:
    cfg = config or ApiConfig()
    repository = repo or RedisStateRepository(cfg.redis_url)
    hub = MarketHub(repository, cfg)
    consumer = (
        SignalsConsumer(
            cfg.kafka_bootstrap_servers,
            cfg.signals_topic,
            cfg.consumer_group_prefix,
            hub.broadcast_signal,
        )
        if cfg.signals_consumer_enabled
        else None
    )

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await repository.connect()
        stop = asyncio.Event()
        tasks = [asyncio.create_task(hub.run_poller(stop), name="ws-poller")]
        if consumer is not None:
            tasks.append(asyncio.create_task(consumer.run(stop), name="signals-consumer"))
        try:
            yield
        finally:
            stop.set()
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await repository.close()

    app = FastAPI(
        title="Market Data Streaming API",
        version="1.0.0",
        description="Read-only API over the Redis materialized view of market state.",
        lifespan=lifespan,
    )
    app.state.config = cfg
    app.state.repo = repository
    app.state.hub = hub
    app.state.signals_consumer = consumer

    app.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_origins,
        allow_methods=["GET"],
        allow_headers=["*"],
    )
    app.mount("/metrics", make_asgi_app())

    @app.middleware("http")
    async def timing(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        started = time.perf_counter()
        response = await call_next(request)
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")
        if not path.startswith("/metrics"):
            prom.REQUESTS.labels(request.method, path, str(response.status_code)).observe(
                time.perf_counter() - started
            )
        return response

    @app.exception_handler(StateUnavailable)
    async def state_unavailable(_: Request, exc: StateUnavailable) -> JSONResponse:
        prom.REDIS_ERRORS.inc()
        return JSONResponse(
            status_code=503,
            content={"detail": "Market state store unavailable", "code": "STATE_UNAVAILABLE"},
        )

    def get_repo() -> RedisStateRepository:
        return repository

    Repo = Annotated[RedisStateRepository, Depends(get_repo)]

    def symbol_param(
        symbol: Annotated[str, Path(min_length=1, max_length=16, description="e.g. AAPL")],
    ) -> str:
        sym = normalize_symbol(symbol)
        if sym is None:
            raise HTTPException(status_code=422, detail=f"Invalid symbol format: {symbol!r}")
        return sym

    Symbol = Annotated[str, Depends(symbol_param)]

    async def guarded[T](coro: Awaitable[T]) -> T:
        try:
            return await coro
        except (RedisError, OSError, RuntimeError) as exc:
            logger.warning("Redis read failed: %s", exc)
            raise StateUnavailable() from exc

    # ------------------------------------------------------------------
    # Health
    # ------------------------------------------------------------------

    @app.get("/health", response_model=HealthResponse, tags=["health"])
    async def health() -> HealthResponse:
        """Liveness: the process is up and serving requests."""
        return HealthResponse(status="ok")

    @app.get("/ready", response_model=ReadyResponse, tags=["health"])
    async def ready(repo: Repo, response: Response) -> ReadyResponse:
        """Readiness: Redis (required) and the signals consumer (informational)."""
        redis_ok = await repo.ping()
        consumer_ok = consumer.connected if consumer is not None else None
        if not redis_ok:
            response.status_code = 503
        return ReadyResponse(
            status="ready" if redis_ok else "not_ready",
            redis=redis_ok,
            signals_consumer=consumer_ok,
        )

    # ------------------------------------------------------------------
    # Market data
    # ------------------------------------------------------------------

    @app.get("/api/v1/market", response_model=MarketList, tags=["market"])
    async def list_market(repo: Repo) -> MarketList:
        symbols = await guarded(repo.list_symbols())
        markets = await guarded(repo.get_multiple_market_states(symbols))
        metrics = await guarded(repo.get_multiple_metrics_states(symbols))
        items = [
            MarketSnapshot.build(m, metrics.get(sym))
            for sym, m in sorted(markets.items())
            if m is not None
        ]
        return MarketList(count=len(items), items=items)

    @app.get("/api/v1/market/{symbol}", response_model=MarketSnapshot, tags=["market"])
    async def get_market(symbol: Symbol, repo: Repo) -> MarketSnapshot:
        market = await guarded(repo.get_market_state(symbol))
        if market is None:
            raise HTTPException(status_code=404, detail=f"No market state for {symbol}")
        metrics = await guarded(repo.get_metrics_state(symbol))
        return MarketSnapshot.build(market, metrics)

    @app.get("/api/v1/market/{symbol}/metrics", response_model=MetricsResponse, tags=["market"])
    async def get_metrics(symbol: Symbol, repo: Repo) -> MetricsResponse:
        metrics = await guarded(repo.get_metrics_state(symbol))
        if metrics is None:
            raise HTTPException(status_code=404, detail=f"No metrics for {symbol}")
        return MetricsResponse.build(metrics)

    @app.get(
        "/api/v1/market/{symbol}/signal",
        response_model=SignalResponse,
        response_model_by_alias=True,
        tags=["signals"],
    )
    async def get_signal(symbol: Symbol, repo: Repo) -> SignalResponse:
        signal = await guarded(repo.get_signal(symbol))
        if signal is None:
            raise HTTPException(status_code=404, detail=f"No signal for {symbol}")
        return SignalResponse.build(signal)

    @app.get(
        "/api/v1/signals",
        response_model=SignalList,
        response_model_by_alias=True,
        tags=["signals"],
    )
    async def recent_signals(
        repo: Repo, limit: Annotated[int, Query(ge=1, le=100)] = 50
    ) -> SignalList:
        signals = await guarded(repo.get_recent_signals(limit))
        return SignalList(count=len(signals), items=[SignalResponse.build(s) for s in signals])

    @app.get("/api/v1/system", response_model=SystemStatus, tags=["health"])
    async def system(repo: Repo) -> SystemStatus:
        redis_ok = await repo.ping()
        symbols = 0
        if redis_ok:
            try:
                symbols = len(await repo.list_symbols())
            except (RedisError, OSError) as exc:
                logger.debug("list_symbols failed: %s", exc)
        last = hub.last_market_update
        return SystemStatus(
            redis=redis_ok,
            signals_consumer=consumer.connected if consumer is not None else None,
            websocket_clients=hub.client_count,
            symbols=symbols,
            last_market_update=last.isoformat().replace("+00:00", "Z") if last else None,
        )

    # ------------------------------------------------------------------
    # WebSocket
    # ------------------------------------------------------------------

    @app.websocket("/ws/market")
    async def ws_market(ws: WebSocket) -> None:
        client = await hub.connect(ws)
        try:
            while True:
                text = await ws.receive_text()
                await hub.handle_message(client, text)
        except WebSocketDisconnect:
            pass
        finally:
            hub.disconnect(client)

    return app
