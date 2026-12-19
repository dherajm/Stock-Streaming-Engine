"""WebSocket server for the market data simulator.

This module provides the asyncio-based WebSocket server that streams market
events to connected clients.

Protocol
--------
The server speaks a simple line-delimited JSON protocol.

Server → Client (market event):
    Each message is a complete JSON object representing either a valid
    MarketEvent or (at configured rates) a malformed test payload.

Client → Server (optional subscription):
    The client may optionally send a JSON object with the shape::

        {"action": "subscribe", "symbols": ["AAPL", "NVDA"]}

    or::

        {"action": "unsubscribe", "symbols": ["AAPL"]}

    If no subscription message is received the server streams all configured
    symbols.

The subscription protocol is intentionally minimal — it mirrors the
upstream subscription semantics described in docs/event-schema.md §26.

Connection management
---------------------
- Each client has an independent subscription set.
- When a client disconnects the server silently removes it.
- Multiple simultaneous clients are supported.
- The server logs connections and disconnections at INFO level.
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
from typing import Any

import websockets
import websockets.exceptions
from websockets.asyncio.server import ServerConnection, serve

from simulator.config import SimulatorConfig
from simulator.engine import SimulatorEngine

logger = logging.getLogger(__name__)


class SimulatorServer:
    """Manages the WebSocket server lifetime and per-client state.

    Parameters
    ----------
    config:
        Simulator configuration.
    engine:
        Shared event generator.  Passed in rather than created internally so
        that tests can inject a pre-configured engine.
    """

    def __init__(self, config: SimulatorConfig, engine: SimulatorEngine) -> None:
        self._config = config
        self._engine = engine
        # Maps connection → set of subscribed symbols (None means all).
        self._subscriptions: dict[ServerConnection, set[str] | None] = {}
        self._server: Any = None  # the websockets Server object
        self._running = False
        self._stop_event: asyncio.Event = asyncio.Event()

    # ------------------------------------------------------------------
    # Public control
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Start the WebSocket server and block until stopped."""
        self._running = True
        self._stop_event.clear()
        async with serve(
            self._handle_client,
            self._config.host,
            self._config.port,
            ping_interval=20,
            ping_timeout=10,
        ) as server:
            self._server = server
            logger.info(
                "Market simulator WebSocket server listening on ws://%s:%d",
                self._config.host,
                self._config.port,
            )
            # Broadcast task runs concurrently.
            broadcast_task = asyncio.create_task(self._broadcast_loop())
            try:
                await self._stop_event.wait()
            finally:
                broadcast_task.cancel()
                try:
                    await broadcast_task
                except asyncio.CancelledError:
                    pass
        logger.info("Simulator server stopped.")

    async def stop(self) -> None:
        """Signal the server to stop."""
        self._running = False
        self._stop_event.set()
        if self._server is not None:
            self._server.close()

    # ------------------------------------------------------------------
    # Client handling
    # ------------------------------------------------------------------

    async def _handle_client(self, websocket: ServerConnection) -> None:
        """Handle a single client connection."""
        peer = websocket.remote_address
        logger.info("Client connected: %s", peer)
        # Default: receive all symbols.
        self._subscriptions[websocket] = None

        try:
            async for raw_message in websocket:
                await self._process_client_message(websocket, raw_message)
        except websockets.exceptions.ConnectionClosedOK:
            logger.info("Client disconnected cleanly: %s", peer)
        except websockets.exceptions.ConnectionClosedError as exc:
            logger.warning("Client connection closed with error: %s — %s", peer, exc)
        except Exception as exc:  # noqa: BLE001
            logger.error("Unexpected error handling client %s: %s", peer, exc)
        finally:
            self._subscriptions.pop(websocket, None)
            logger.info("Client removed: %s", peer)

    async def _process_client_message(self, websocket: ServerConnection, raw: str | bytes) -> None:
        """Parse and act on a subscription message from the client."""
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        try:
            msg: dict[str, Any] = json.loads(raw)
        except json.JSONDecodeError:
            logger.warning("Received non-JSON message from client: %r", raw[:200])
            return

        action = msg.get("action", "")
        symbols_raw: Any = msg.get("symbols", [])
        if not isinstance(symbols_raw, list):
            symbols_raw = []
        symbols = {s.upper() for s in symbols_raw if isinstance(s, str)}

        valid_symbols = set(self._engine.symbols)

        if action == "subscribe":
            current = self._subscriptions.get(websocket)
            if current is None:
                # Was receiving all — now restrict to the requested set.
                self._subscriptions[websocket] = symbols & valid_symbols
            else:
                current |= symbols & valid_symbols
            logger.info(
                "Client %s subscribed to: %s",
                websocket.remote_address,
                symbols & valid_symbols,
            )
        elif action == "unsubscribe":
            current = self._subscriptions.get(websocket)
            if current is not None:
                current -= symbols
            logger.info(
                "Client %s unsubscribed from: %s",
                websocket.remote_address,
                symbols,
            )
        else:
            logger.warning("Unknown action from client: %r", action)

    # ------------------------------------------------------------------
    # Broadcast loop
    # ------------------------------------------------------------------

    async def _broadcast_loop(self) -> None:
        """Continuously generate and broadcast events to all clients.

        The loop cycles through symbols round-robin.  The inter-event sleep
        is calculated from ``events_per_second``.
        """
        symbols = self._engine.symbols
        if not symbols:
            logger.warning("No symbols configured — broadcast loop idle.")
            return

        n_symbols = len(symbols)
        # Seconds between events (total rate divided evenly across symbols).
        sleep_interval = 1.0 / self._config.events_per_second

        idx = 0
        while self._running:
            symbol = symbols[idx % n_symbols]
            idx += 1

            payloads = self._engine.generate_with_scenarios(symbol)

            if self._subscriptions:
                await self._send_payloads(symbol, payloads)

            await asyncio.sleep(sleep_interval)

    async def _send_payloads(self, symbol: str, payloads: list[str]) -> None:
        """Send payloads to all clients subscribed to *symbol*."""
        if not self._subscriptions:
            return

        disconnected: list[ServerConnection] = []
        for ws, subscribed in list(self._subscriptions.items()):
            # subscribed is None  → receives all symbols
            # subscribed is a set → receives only those symbols
            if subscribed is not None and symbol not in subscribed:
                continue
            for payload in payloads:
                try:
                    await ws.send(payload)
                except (
                    websockets.exceptions.ConnectionClosedOK,
                    websockets.exceptions.ConnectionClosedError,
                ):
                    disconnected.append(ws)
                    break
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Failed to send to client: %s", exc)
                    disconnected.append(ws)
                    break

        for ws in disconnected:
            self._subscriptions.pop(ws, None)


# ---------------------------------------------------------------------------
# Entry helpers
# ---------------------------------------------------------------------------


def build_server(config: SimulatorConfig) -> SimulatorServer:
    """Construct a ``SimulatorServer`` from config."""
    engine = SimulatorEngine(config)
    return SimulatorServer(config, engine)


async def run(config: SimulatorConfig) -> None:
    """Run the simulator until interrupted."""
    server = build_server(config)

    loop = asyncio.get_running_loop()

    def _handle_signal() -> None:
        logger.info("Shutdown signal received.")
        loop.create_task(server.stop())

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _handle_signal)
        except NotImplementedError:
            # Windows does not support add_signal_handler for all signals.
            pass

    await server.start()
