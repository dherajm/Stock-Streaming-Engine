"""Unit tests for the REST API (Stage 11) and /ws/market (Stage 12).

Uses an in-memory repository so tests are independent of Redis and Kafka.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError as RedisConnectionError

from services.api.app import create_app
from services.api.config import ApiConfig
from shared.models import MarketState, MetricsState, SignalEvent, SignalType
from shared.repository import RedisStateRepository

T0 = datetime(2026, 9, 4, 12, 0, tzinfo=UTC)


class FakeRepo(RedisStateRepository):
    """In-memory stand-in for the Redis repository."""

    def __init__(self) -> None:
        super().__init__()
        self.market: dict[str, MarketState] = {}
        self.metrics: dict[str, MetricsState] = {}
        self.signals: dict[str, SignalEvent] = {}
        self.recent: list[SignalEvent] = []
        self.down = False

    def _check(self) -> None:
        if self.down:
            raise RedisConnectionError("redis down")

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def ping(self) -> bool:
        return not self.down

    async def set_market_state(self, state: MarketState) -> None:
        self.market[state.symbol] = state

    async def get_market_state(self, symbol: str) -> MarketState | None:
        self._check()
        return self.market.get(symbol.upper())

    async def get_multiple_market_states(self, symbols: list[str]) -> dict[str, MarketState | None]:
        self._check()
        return {s.upper(): self.market.get(s.upper()) for s in symbols}

    async def list_symbols(self) -> list[str]:
        self._check()
        return sorted(self.market)

    async def get_metrics_state(self, symbol: str) -> MetricsState | None:
        self._check()
        return self.metrics.get(symbol.upper())

    async def get_multiple_metrics_states(
        self, symbols: list[str]
    ) -> dict[str, MetricsState | None]:
        self._check()
        return {s.upper(): self.metrics.get(s.upper()) for s in symbols}

    async def get_signal(self, symbol: str) -> SignalEvent | None:
        self._check()
        return self.signals.get(symbol.upper())

    async def get_recent_signals(self, limit: int = 50) -> list[SignalEvent]:
        self._check()
        return self.recent[:limit]


def _market(sym: str, price: str, at: datetime = T0) -> MarketState:
    return MarketState(
        symbol=sym,
        price=Decimal(price),
        quantity=Decimal("100"),
        change_pct=Decimal("1.25"),
        event_time=at,
        updated_at=at,
    )


def _signal(sym: str) -> SignalEvent:
    return SignalEvent(
        event_id=f"evt-{sym}",
        symbol=sym,
        signal_type=SignalType.VOLATILITY_SPIKE,
        price=Decimal("154.28"),
        log_return=0.0214,
        rolling_mean=0.0003,
        rolling_volatility=0.0049,
        z_score=4.37,
        event_time=T0,
        generated_at=T0,
        model_version="volatility-v1",
    )


@pytest.fixture
def repo() -> FakeRepo:
    r = FakeRepo()
    r.market["AAPL"] = _market("AAPL", "228.42")
    r.market["NVDA"] = _market("NVDA", "154.28")
    r.metrics["AAPL"] = MetricsState(
        symbol="AAPL", volatility=0.0042, z_score=1.12, observations=99, updated_at=T0
    )
    r.signals["NVDA"] = _signal("NVDA")
    r.recent = [_signal("NVDA")]
    return r


@pytest.fixture
def client(repo: FakeRepo) -> Iterator[TestClient]:
    cfg = ApiConfig(
        signals_consumer_enabled=False, poll_interval_seconds=0.05, symbols="AAPL,NVDA,MSFT"
    )
    with TestClient(create_app(cfg, repo)) as c:
        yield c


# ---------------------------------------------------------------------------
# REST
# ---------------------------------------------------------------------------


class TestRest:
    def test_health(self, client: TestClient) -> None:
        assert client.get("/health").json() == {"status": "ok"}

    def test_ready(self, client: TestClient, repo: FakeRepo) -> None:
        r = client.get("/ready")
        assert r.status_code == 200 and r.json()["redis"] is True
        repo.down = True
        r = client.get("/ready")
        assert r.status_code == 503 and r.json()["status"] == "not_ready"

    def test_list_market(self, client: TestClient) -> None:
        body = client.get("/api/v1/market").json()
        assert body["count"] == 2
        aapl = next(i for i in body["items"] if i["symbol"] == "AAPL")
        assert aapl["price"] == 228.42
        assert aapl["volatility"] == 0.0042
        assert aapl["z_score"] == 1.12
        assert aapl["event_time"].endswith("Z")

    def test_get_market_case_insensitive(self, client: TestClient) -> None:
        r = client.get("/api/v1/market/aapl")
        assert r.status_code == 200
        assert r.json()["symbol"] == "AAPL"
        assert r.json()["change_pct"] == 1.25

    def test_missing_symbol_404(self, client: TestClient) -> None:
        r = client.get("/api/v1/market/MSFT")
        assert r.status_code == 404

    @pytest.mark.parametrize("bad", ["AA$PL", "-AAPL", "A" * 17])
    def test_invalid_symbol_422(self, client: TestClient, bad: str) -> None:
        assert client.get(f"/api/v1/market/{bad}").status_code == 422

    def test_metrics(self, client: TestClient) -> None:
        body = client.get("/api/v1/market/AAPL/metrics").json()
        assert body["observations"] == 99 and body["volatility"] == 0.0042
        assert client.get("/api/v1/market/NVDA/metrics").status_code == 404

    def test_signal_uses_contract_field_names(self, client: TestClient) -> None:
        body = client.get("/api/v1/market/NVDA/signal").json()
        assert body["signal_type"] == "VOLATILITY_SPIKE"
        assert body["return"] == 0.0214
        assert body["z_score"] == 4.37
        assert client.get("/api/v1/market/AAPL/signal").status_code == 404

    def test_recent_signals(self, client: TestClient) -> None:
        body = client.get("/api/v1/signals?limit=5").json()
        assert body["count"] == 1 and body["items"][0]["symbol"] == "NVDA"
        assert client.get("/api/v1/signals?limit=0").status_code == 422

    def test_dependency_failure_returns_503(self, client: TestClient, repo: FakeRepo) -> None:
        repo.down = True
        for url in ["/api/v1/market", "/api/v1/market/AAPL", "/api/v1/signals"]:
            r = client.get(url)
            assert r.status_code == 503, url
            assert r.json()["code"] == "STATE_UNAVAILABLE"
            assert "Traceback" not in r.text

    def test_system_status(self, client: TestClient) -> None:
        body = client.get("/api/v1/system").json()
        assert body["redis"] is True and body["symbols"] == 2
        assert body["signals_consumer"] is None

    def test_metrics_endpoint(self, client: TestClient) -> None:
        client.get("/health")
        text = client.get("/metrics/").text
        assert "api_request_seconds" in text

    def test_openapi_lists_endpoints(self, client: TestClient) -> None:
        paths = client.get("/openapi.json").json()["paths"]
        for p in [
            "/health",
            "/ready",
            "/api/v1/market",
            "/api/v1/market/{symbol}",
            "/api/v1/market/{symbol}/metrics",
            "/api/v1/market/{symbol}/signal",
        ]:
            assert p in paths


# ---------------------------------------------------------------------------
# WebSocket
# ---------------------------------------------------------------------------


def _recv_until(ws: Any, msg_type: str, limit: int = 20) -> dict[str, Any]:
    for _ in range(limit):
        msg = ws.receive_json()
        if msg["type"] == msg_type:
            return msg  # type: ignore[no-any-return]
    raise AssertionError(f"no {msg_type} message received")


class TestWebSocket:
    def test_welcome_and_subscribe_snapshot(self, client: TestClient) -> None:
        with client.websocket_connect("/ws/market") as ws:
            welcome = ws.receive_json()
            assert welcome["type"] == "welcome" and "AAPL" in welcome["symbols"]
            ws.send_json({"action": "subscribe", "symbols": ["aapl", "NVDA"]})
            ack = ws.receive_json()
            assert ack == {"type": "subscribed", "symbols": ["AAPL", "NVDA"]}
            snaps = {ws.receive_json()["symbol"], ws.receive_json()["symbol"]}
            assert snaps == {"AAPL", "NVDA"}

    def test_live_update_pushed_on_change(self, client: TestClient, repo: FakeRepo) -> None:
        with client.websocket_connect("/ws/market") as ws:
            ws.receive_json()
            ws.send_json({"action": "subscribe", "symbols": ["AAPL"]})
            _recv_until(ws, "subscribed")
            _recv_until(ws, "market_update")  # snapshot
            repo.market["AAPL"] = _market("AAPL", "230.00", T0 + timedelta(seconds=1))
            upd = _recv_until(ws, "market_update")
            assert upd["price"] == 230.0
            assert upd["volatility"] == 0.0042

    def test_unsubscribe_stops_updates(self, client: TestClient, repo: FakeRepo) -> None:
        with client.websocket_connect("/ws/market") as ws:
            ws.receive_json()
            ws.send_json({"action": "subscribe", "symbols": ["AAPL", "NVDA"]})
            _recv_until(ws, "subscribed")
            ws.send_json({"action": "unsubscribe", "symbols": ["AAPL"]})
            assert _recv_until(ws, "unsubscribed")["symbols"] == ["AAPL"]
            repo.market["AAPL"] = _market("AAPL", "231", T0 + timedelta(seconds=5))
            repo.market["NVDA"] = _market("NVDA", "160", T0 + timedelta(seconds=5))
            upd = _recv_until(ws, "market_update")
            while upd["symbol"] == "NVDA" and upd["price"] != 160.0:
                upd = _recv_until(ws, "market_update")
            assert upd["symbol"] == "NVDA"
            ws.send_json({"action": "ping"})
            # Nothing for AAPL may arrive before the pong.
            while True:
                m = ws.receive_json()
                if m["type"] == "pong":
                    break
                assert m.get("symbol") != "AAPL"

    @pytest.mark.parametrize(
        "payload,code",
        [
            ("not json", "INVALID_JSON"),
            ("[1,2]", "INVALID_MESSAGE"),
            ('{"action": "dance"}', "UNKNOWN_ACTION"),
            ('{"action": "subscribe"}', "INVALID_SUBSCRIPTION"),
            ('{"action": "subscribe", "symbols": []}', "INVALID_SUBSCRIPTION"),
            ('{"action": "subscribe", "symbols": ["BAD$"]}', "INVALID_SUBSCRIPTION"),
            ('{"action": "subscribe", "symbols": ["XYZ"]}', "INVALID_SUBSCRIPTION"),
            ('{"action": "subscribe", "symbols": [42]}', "INVALID_SUBSCRIPTION"),
        ],
    )
    def test_malformed_messages_get_structured_errors(
        self, client: TestClient, payload: str, code: str
    ) -> None:
        with client.websocket_connect("/ws/market") as ws:
            ws.receive_json()
            ws.send_text(payload)
            err = ws.receive_json()
            assert err["type"] == "error" and err["code"] == code
            assert "Traceback" not in err["message"]
            # Connection stays usable after an error.
            ws.send_json({"action": "ping"})
            assert ws.receive_json()["type"] == "pong"

    def test_unknown_symbol_message(self, client: TestClient) -> None:
        with client.websocket_connect("/ws/market") as ws:
            ws.receive_json()
            ws.send_json({"action": "subscribe", "symbols": ["XYZ"]})
            assert ws.receive_json()["message"] == "Unknown symbol: XYZ"

    def test_oversized_message_rejected(self, client: TestClient) -> None:
        with client.websocket_connect("/ws/market") as ws:
            ws.receive_json()
            ws.send_text('{"action":"subscribe","symbols":["' + "A" * 5000 + '"]}')
            assert ws.receive_json()["code"] == "MESSAGE_TOO_LARGE"

    def test_multiple_clients_independent(self, client: TestClient, repo: FakeRepo) -> None:
        with (
            client.websocket_connect("/ws/market") as a,
            client.websocket_connect("/ws/market") as b,
        ):
            a.receive_json()
            b.receive_json()
            a.send_json({"action": "subscribe", "symbols": ["AAPL"]})
            b.send_json({"action": "subscribe", "symbols": ["NVDA"]})
            assert _recv_until(a, "market_update")["symbol"] == "AAPL"
            assert _recv_until(b, "market_update")["symbol"] == "NVDA"
            assert client.get("/api/v1/system").json()["websocket_clients"] == 2

    def test_disconnect_cleans_up(self, client: TestClient) -> None:
        with client.websocket_connect("/ws/market") as ws:
            ws.receive_json()
            ws.send_json({"action": "subscribe", "symbols": ["AAPL"]})
            _recv_until(ws, "subscribed")
        for _ in range(50):
            if client.get("/api/v1/system").json()["websocket_clients"] == 0:
                break
            asyncio.run(asyncio.sleep(0.02))
        assert client.get("/api/v1/system").json()["websocket_clients"] == 0

    def test_signal_broadcast_to_subscribers(self, client: TestClient) -> None:
        hub = client.app.state.hub  # type: ignore[attr-defined]
        with client.websocket_connect("/ws/market") as ws:
            ws.receive_json()
            ws.send_json({"action": "subscribe", "symbols": ["NVDA"]})
            _recv_until(ws, "subscribed")
            client.portal.call(hub.broadcast_signal, _signal("NVDA"))  # type: ignore[union-attr]
            sig = _recv_until(ws, "signal")
            assert sig["signal_type"] == "VOLATILITY_SPIKE"
            assert sig["z_score"] == 4.37
            assert sig["rolling_volatility"] == 0.0049

    def test_redis_outage_during_subscribe(self, client: TestClient, repo: FakeRepo) -> None:
        with client.websocket_connect("/ws/market") as ws:
            ws.receive_json()
            repo.down = True
            ws.send_json({"action": "subscribe", "symbols": ["AAPL"]})
            _recv_until(ws, "subscribed")
            assert _recv_until(ws, "error")["code"] == "STATE_UNAVAILABLE"


class _StalledWebSocket:
    """Minimal WebSocket double whose sends never complete."""

    def __init__(self) -> None:
        from starlette.websockets import WebSocketState

        self.application_state = WebSocketState.CONNECTED
        self.closed_with: int | None = None

    async def send_text(self, _data: str) -> None:
        await asyncio.sleep(3600)

    async def close(self, code: int = 1000) -> None:
        self.closed_with = code


class TestSlowClient:
    async def test_slow_client_is_dropped_without_blocking(self) -> None:
        from services.api.hub import Client, MarketHub

        cfg = ApiConfig(signals_consumer_enabled=False, send_timeout_seconds=0.05)
        hub = MarketHub(FakeRepo(), cfg)
        ws = _StalledWebSocket()
        client = Client(ws)  # type: ignore[arg-type]
        hub._clients[client.id] = client

        started = asyncio.get_running_loop().time()
        sent = await hub.send(client, {"type": "ping"})
        elapsed = asyncio.get_running_loop().time() - started

        assert sent is False
        assert hub.client_count == 0
        assert ws.closed_with == 1013
        assert elapsed < 1.0
