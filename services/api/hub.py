"""WebSocket subscription hub for ``/ws/market`` (Stage 12).

* Market updates: a poller reads the Redis materialized view for every symbol
  that at least one client subscribes to, and pushes a ``market_update`` when
  ``updated_at`` changes. Redis stays a view, not an event transport
  (docs/event-schema.md §31, ADR-019).
* Signal updates: pushed as they arrive from the API's own ``market.signals``
  consumer group.
* Slow clients are disconnected rather than allowed to stall the broadcast.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime

from fastapi import WebSocket
from redis.exceptions import RedisError
from starlette.websockets import WebSocketState

from services.api import metrics as prom
from services.api.config import ApiConfig
from services.api.schemas import (
    MarketSnapshot,
    error_message,
    market_update_message,
    normalize_symbol,
    signal_message,
)
from shared.models import SignalEvent
from shared.repository import RedisStateRepository

logger = logging.getLogger(__name__)

_ids = itertools.count(1)


@dataclass(eq=False)
class Client:
    ws: WebSocket
    id: int = field(default_factory=lambda: next(_ids))
    symbols: set[str] = field(default_factory=set)


class MarketHub:
    def __init__(self, repo: RedisStateRepository, config: ApiConfig) -> None:
        self._repo = repo
        self._config = config
        self._clients: dict[int, Client] = {}
        self._last_sent: dict[str, datetime] = {}
        self._redis_symbols: set[str] = set()
        self._last_symbol_refresh = 0.0
        self.last_market_update: datetime | None = None

    @property
    def client_count(self) -> int:
        return len(self._clients)

    def subscriptions(self) -> set[str]:
        out: set[str] = set()
        for c in self._clients.values():
            out |= c.symbols
        return out

    async def known_symbols(self) -> set[str]:
        loop = asyncio.get_running_loop()
        if loop.time() - self._last_symbol_refresh > 5.0:
            try:
                self._redis_symbols = set(await self._repo.list_symbols())
                self._last_symbol_refresh = loop.time()
            except (RedisError, OSError, RuntimeError) as exc:
                logger.debug("Could not refresh symbols from Redis: %s", exc)
        return set(self._config.symbols) | self._redis_symbols

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    async def connect(self, ws: WebSocket) -> Client:
        await ws.accept()
        client = Client(ws)
        self._clients[client.id] = client
        prom.WS_CLIENTS.set(len(self._clients))
        await self.send(
            client,
            {"type": "welcome", "symbols": sorted(await self.known_symbols())},
        )
        return client

    def disconnect(self, client: Client) -> None:
        if self._clients.pop(client.id, None) is not None:
            prom.WS_CLIENTS.set(len(self._clients))

    async def send(self, client: Client, message: dict[str, object]) -> bool:
        """Send with a timeout; drop the client if it cannot keep up."""
        if client.ws.application_state != WebSocketState.CONNECTED:
            self.disconnect(client)
            return False
        try:
            await asyncio.wait_for(
                client.ws.send_text(json.dumps(message)), self._config.send_timeout_seconds
            )
        except TimeoutError:
            prom.WS_SLOW_DISCONNECTS.inc()
            logger.warning("Dropping slow WebSocket client %d", client.id)
            self.disconnect(client)
            try:
                await client.ws.close(code=1013)
            except (RuntimeError, OSError) as exc:
                logger.debug("Close of slow client %d failed: %s", client.id, exc)
            return False
        except (RuntimeError, OSError) as exc:  # connection already gone
            logger.debug("Send to client %d failed: %s", client.id, exc)
            self.disconnect(client)
            return False
        prom.WS_MESSAGES.labels(str(message.get("type", "unknown"))).inc()
        return True

    async def send_error(self, client: Client, code: str, msg: str) -> None:
        prom.WS_CLIENT_ERRORS.labels(code).inc()
        await self.send(client, error_message(code, msg))

    # ------------------------------------------------------------------
    # Client messages
    # ------------------------------------------------------------------

    async def handle_message(self, client: Client, text: str) -> None:
        if len(text.encode("utf-8")) > self._config.max_message_bytes:
            await self.send_error(client, "MESSAGE_TOO_LARGE", "Message exceeds size limit")
            return
        try:
            msg = json.loads(text)
        except json.JSONDecodeError:
            await self.send_error(client, "INVALID_JSON", "Message is not valid JSON")
            return
        if not isinstance(msg, dict):
            await self.send_error(client, "INVALID_MESSAGE", "Message must be a JSON object")
            return

        action = msg.get("action")
        if action == "ping":
            await self.send(client, {"type": "pong"})
            return
        if action not in ("subscribe", "unsubscribe"):
            await self.send_error(
                client, "UNKNOWN_ACTION", "Supported actions: subscribe, unsubscribe, ping"
            )
            return

        raw_symbols = msg.get("symbols")
        if not isinstance(raw_symbols, list) or not raw_symbols:
            await self.send_error(
                client, "INVALID_SUBSCRIPTION", "'symbols' must be a non-empty list"
            )
            return

        symbols: list[str] = []
        for raw in raw_symbols:
            sym = normalize_symbol(raw) if isinstance(raw, str) else None
            if sym is None:
                await self.send_error(client, "INVALID_SUBSCRIPTION", f"Invalid symbol: {raw!r}")
                return
            symbols.append(sym)

        if action == "unsubscribe":
            client.symbols -= set(symbols)
            await self.send(client, {"type": "unsubscribed", "symbols": sorted(symbols)})
            return

        known = await self.known_symbols()
        unknown = [s for s in symbols if s not in known]
        if unknown:
            await self.send_error(
                client, "INVALID_SUBSCRIPTION", f"Unknown symbol: {', '.join(unknown)}"
            )
            return
        if len(client.symbols | set(symbols)) > self._config.max_symbols_per_client:
            await self.send_error(
                client,
                "SUBSCRIPTION_LIMIT",
                f"At most {self._config.max_symbols_per_client} symbols per connection",
            )
            return
        new = set(symbols) - client.symbols
        client.symbols |= set(symbols)
        await self.send(client, {"type": "subscribed", "symbols": sorted(client.symbols)})
        if new:
            await self._send_snapshots(client, sorted(new))

    async def _send_snapshots(self, client: Client, symbols: list[str]) -> None:
        try:
            markets = await self._repo.get_multiple_market_states(symbols)
            metrics = await self._repo.get_multiple_metrics_states(symbols)
        except (RedisError, OSError, RuntimeError) as exc:
            prom.REDIS_ERRORS.inc()
            await self.send_error(
                client, "STATE_UNAVAILABLE", "Market state temporarily unavailable"
            )
            logger.warning("Snapshot read failed: %s", exc)
            return
        for sym in symbols:
            m = markets.get(sym)
            if m is not None:
                await self.send(
                    client, market_update_message(MarketSnapshot.build(m, metrics.get(sym)))
                )

    # ------------------------------------------------------------------
    # Broadcast paths
    # ------------------------------------------------------------------

    async def poll_once(self) -> int:
        """Push changed market state to subscribers. Returns messages sent."""
        symbols = sorted(self.subscriptions())
        if not symbols:
            return 0
        try:
            markets = await self._repo.get_multiple_market_states(symbols)
            metrics = await self._repo.get_multiple_metrics_states(symbols)
        except (RedisError, OSError, RuntimeError) as exc:
            prom.REDIS_ERRORS.inc()
            logger.warning("Market poll failed: %s", exc)
            return 0

        sent = 0
        for sym in symbols:
            m = markets.get(sym)
            if m is None or self._last_sent.get(sym) == m.updated_at:
                continue
            self._last_sent[sym] = m.updated_at
            if self.last_market_update is None or m.updated_at > self.last_market_update:
                self.last_market_update = m.updated_at
            msg = market_update_message(MarketSnapshot.build(m, metrics.get(sym)))
            targets = [c for c in list(self._clients.values()) if sym in c.symbols]
            results = await asyncio.gather(*(self.send(c, msg) for c in targets))
            sent += sum(1 for ok in results if ok)
        return sent

    async def run_poller(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            await self.poll_once()
            try:
                await asyncio.wait_for(stop.wait(), self._config.poll_interval_seconds)
            except TimeoutError:
                pass

    async def broadcast_signal(self, signal: SignalEvent) -> int:
        msg = signal_message(signal)
        targets = [c for c in list(self._clients.values()) if signal.symbol in c.symbols]
        results = await asyncio.gather(*(self.send(c, msg) for c in targets))
        return sum(1 for ok in results if ok)
