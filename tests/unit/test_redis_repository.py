"""Unit tests for MarketState model and Redis repository abstraction.

Covers:
- MarketState serialization and deserialization (to_redis_dict, from_redis_dict)
- change_pct calculations (first event vs subsequent events)
- RedisMarketStateRepository methods (set, get, multi-get, delete, clear, ping)
- StreamProcessor materialization integration and non-blocking failure boundaries
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from services.stream_processor.config import ProcessorConfig
from services.stream_processor.processor import StreamProcessor
from services.stream_processor.repository import RedisMarketStateRepository
from services.stream_processor.state import ProcessingStatus, StateStore
from shared.models import EventType, MarketEvent, MarketState

# ---------------------------------------------------------------------------
# MarketState Model Unit Tests
# ---------------------------------------------------------------------------


class TestMarketStateModel:
    """Unit tests for canonical MarketState schema and Redis conversions."""

    def test_valid_market_state(self) -> None:
        now = datetime.now(UTC)
        st = MarketState(
            symbol="aapl",
            price=Decimal("150.25"),
            quantity=Decimal("100"),
            change_pct=Decimal("1.2500"),
            event_time=now,
        )
        assert st.symbol == "AAPL"
        assert st.price == Decimal("150.25")
        assert st.quantity == Decimal("100")
        assert st.change_pct == Decimal("1.2500")
        assert st.event_time == now

    def test_negative_price_rejected(self) -> None:
        now = datetime.now(UTC)
        with pytest.raises(ValidationError):
            MarketState(
                symbol="AAPL",
                price=Decimal("-10.00"),
                quantity=Decimal("10"),
                event_time=now,
            )

    def test_zero_price_rejected(self) -> None:
        now = datetime.now(UTC)
        with pytest.raises(ValidationError):
            MarketState(
                symbol="AAPL",
                price=Decimal("0.00"),
                quantity=Decimal("10"),
                event_time=now,
            )

    def test_to_redis_dict_with_change_pct(self) -> None:
        t_event = datetime(2026, 9, 4, 12, 0, 0, tzinfo=UTC)
        t_update = datetime(2026, 9, 4, 12, 0, 1, tzinfo=UTC)
        st = MarketState(
            symbol="NVDA",
            price=Decimal("880.50"),
            quantity=Decimal("50"),
            change_pct=Decimal("2.3500"),
            event_time=t_event,
            updated_at=t_update,
        )
        d = st.to_redis_dict()
        assert d["symbol"] == "NVDA"
        assert d["price"] == "880.50"
        assert d["quantity"] == "50"
        assert d["change_pct"] == "2.3500"
        assert d["event_time"] == "2026-09-04T12:00:00.000000Z"
        assert d["updated_at"] == "2026-09-04T12:00:01.000000Z"

    def test_to_redis_dict_without_change_pct(self) -> None:
        t_event = datetime(2026, 9, 4, 12, 0, 0, tzinfo=UTC)
        st = MarketState(
            symbol="GOOG",
            price=Decimal("175.00"),
            quantity=Decimal("20"),
            change_pct=None,
            event_time=t_event,
        )
        d = st.to_redis_dict()
        assert d["change_pct"] == ""

    def test_from_redis_dict_strings(self) -> None:
        raw = {
            "symbol": "MSFT",
            "price": "415.75",
            "quantity": "250",
            "change_pct": "-0.4500",
            "event_time": "2026-09-04T12:00:00.000000Z",
            "updated_at": "2026-09-04T12:00:01.000000Z",
        }
        st = MarketState.from_redis_dict(raw)
        assert st.symbol == "MSFT"
        assert st.price == Decimal("415.75")
        assert st.quantity == Decimal("250")
        assert st.change_pct == Decimal("-0.4500")
        assert st.event_time == datetime(2026, 9, 4, 12, 0, 0, tzinfo=UTC)

    def test_from_redis_dict_bytes(self) -> None:
        raw = {
            b"symbol": b"TSLA",
            b"price": b"245.50",
            b"quantity": b"15",
            b"change_pct": b"",
            b"event_time": b"2026-09-04T12:00:00.000000Z",
            b"updated_at": b"2026-09-04T12:00:01.000000Z",
        }
        st = MarketState.from_redis_dict(raw)
        assert st.symbol == "TSLA"
        assert st.price == Decimal("245.50")
        assert st.quantity == Decimal("15")
        assert st.change_pct is None

    def test_from_redis_dict_empty_raises(self) -> None:
        with pytest.raises(ValueError, match="Empty data"):
            MarketState.from_redis_dict({})


# ---------------------------------------------------------------------------
# Change Percentage Unit Tests
# ---------------------------------------------------------------------------


class TestChangePercentageCalculation:
    """Unit tests verifying change_pct calculation semantics in StateStore."""

    def _make_event(self, symbol: str, price: str, seq: int) -> MarketEvent:
        now = datetime.now(UTC)
        return MarketEvent(
            symbol=symbol,
            exchange="TEST",
            event_type=EventType.TRADE,
            price=Decimal(price),
            quantity=Decimal("10"),
            event_time=now,
            ingest_time=now,
            provider_sequence=seq,
            source="simulator",
        )

    def test_first_event_has_no_change_pct(self) -> None:
        store = StateStore()
        ev = self._make_event("AAPL", "100.00", 1)
        res = store.process_event(ev)
        assert res.status == ProcessingStatus.PROCESSED
        assert res.change_pct is None

        sym_state = store.get_symbol_state("AAPL")
        assert sym_state is not None
        assert sym_state.last_change_pct is None

    def test_second_event_price_increase(self) -> None:
        store = StateStore()
        ev1 = self._make_event("AAPL", "100.00", 1)
        store.process_event(ev1)

        ev2 = self._make_event("AAPL", "110.00", 2)
        res2 = store.process_event(ev2)
        assert res2.status == ProcessingStatus.PROCESSED
        # ((110 - 100) / 100) * 100 = 10.0000%
        assert res2.change_pct == Decimal("10.0000")

    def test_third_event_price_decrease(self) -> None:
        store = StateStore()
        store.process_event(self._make_event("AAPL", "100.00", 1))
        store.process_event(self._make_event("AAPL", "110.00", 2))

        ev3 = self._make_event("AAPL", "99.00", 3)
        res3 = store.process_event(ev3)
        assert res3.status == ProcessingStatus.PROCESSED
        # ((99 - 110) / 110) * 100 = -10.0000%
        assert res3.change_pct == Decimal("-10.0000")

    def test_independent_change_pct_across_symbols(self) -> None:
        store = StateStore()
        store.process_event(self._make_event("AAPL", "100.00", 1))
        store.process_event(self._make_event("MSFT", "200.00", 1))

        res_aapl = store.process_event(self._make_event("AAPL", "105.00", 2))
        res_msft = store.process_event(self._make_event("MSFT", "190.00", 2))

        assert res_aapl.change_pct == Decimal("5.0000")
        assert res_msft.change_pct == Decimal("-5.0000")


# ---------------------------------------------------------------------------
# Redis Repository Unit Tests (Mocked)
# ---------------------------------------------------------------------------


class TestRedisMarketStateRepository:
    """Unit tests for RedisMarketStateRepository operations."""

    @pytest.mark.asyncio
    async def test_unconnected_raises_runtime_error(self) -> None:
        repo = RedisMarketStateRepository()
        with pytest.raises(RuntimeError, match="not connected"):
            await repo.get_market_state("AAPL")

    @pytest.mark.asyncio
    async def test_set_and_get_market_state(self) -> None:
        repo = RedisMarketStateRepository()
        mock_client = AsyncMock()
        repo._client = mock_client

        now = datetime.now(UTC)
        st = MarketState(
            symbol="AAPL",
            price=Decimal("150.00"),
            quantity=Decimal("100"),
            change_pct=Decimal("0.5000"),
            event_time=now,
        )

        await repo.set_market_state(st)
        mock_client.hset.assert_called_once_with(
            "market:AAPL",
            mapping=st.to_redis_dict(),
        )

        mock_client.hgetall.return_value = st.to_redis_dict()
        retrieved = await repo.get_market_state("AAPL")
        assert retrieved is not None
        assert retrieved.symbol == "AAPL"
        assert retrieved.price == Decimal("150.00")
        assert retrieved.change_pct == Decimal("0.5000")

    @pytest.mark.asyncio
    async def test_get_missing_key_returns_none(self) -> None:
        repo = RedisMarketStateRepository()
        mock_client = AsyncMock()
        mock_client.hgetall.return_value = {}
        repo._client = mock_client

        retrieved = await repo.get_market_state("UNKNOWN")
        assert retrieved is None

    @pytest.mark.asyncio
    async def test_get_multiple_market_states(self) -> None:
        from unittest.mock import MagicMock

        repo = RedisMarketStateRepository()
        mock_client = AsyncMock()
        # Real Redis pipeline: queuing commands (hgetall, etc.) is synchronous;
        # only execute() is async. Use MagicMock for the pipe object so that
        # pipe.hgetall(...) calls don't return coroutines.
        mock_pipe = MagicMock()
        mock_pipe.execute = AsyncMock()
        mock_client.pipeline = MagicMock(return_value=mock_pipe)
        repo._client = mock_client

        now = datetime.now(UTC)
        aapl = MarketState(
            symbol="AAPL",
            price=Decimal("150.00"),
            quantity=Decimal("100"),
            event_time=now,
        )
        msft = MarketState(
            symbol="MSFT",
            price=Decimal("400.00"),
            quantity=Decimal("50"),
            event_time=now,
        )

        mock_pipe.execute.return_value = [aapl.to_redis_dict(), msft.to_redis_dict(), {}]

        results = await repo.get_multiple_market_states(["AAPL", "MSFT", "GOOG"])
        assert results["AAPL"] is not None
        assert results["AAPL"].price == Decimal("150.00")
        assert results["MSFT"] is not None
        assert results["MSFT"].price == Decimal("400.00")
        assert results["GOOG"] is None

    @pytest.mark.asyncio
    async def test_delete_market_state(self) -> None:
        repo = RedisMarketStateRepository()
        mock_client = AsyncMock()
        mock_client.delete.return_value = 1
        repo._client = mock_client

        res = await repo.delete_market_state("AAPL")
        assert res is True
        mock_client.delete.assert_called_once_with("market:AAPL")

    @pytest.mark.asyncio
    async def test_ping(self) -> None:
        repo = RedisMarketStateRepository()
        mock_client = AsyncMock()
        mock_client.ping.return_value = True
        repo._client = mock_client

        assert await repo.ping() is True

        mock_client.ping.side_effect = ConnectionError("Redis down")
        assert await repo.ping() is False


# ---------------------------------------------------------------------------
# StreamProcessor Redis Materialization Integration Unit Tests
# ---------------------------------------------------------------------------


class TestProcessorRedisIntegration:
    """Unit tests for StreamProcessor Redis integration and error boundaries."""

    def _make_event(
        self,
        symbol: str,
        price: str,
        seq: int,
        event_id: str | None = None,
    ) -> MarketEvent:
        now = datetime.now(UTC)
        return MarketEvent(
            symbol=symbol,
            exchange="TEST",
            event_type=EventType.TRADE,
            price=Decimal(price),
            quantity=Decimal("10"),
            event_time=now,
            ingest_time=now,
            provider_sequence=seq,
            source="simulator",
            event_id=event_id or f"evt-{seq}",
        )

    @pytest.mark.asyncio
    async def test_accepted_event_updates_redis(self) -> None:
        cfg = ProcessorConfig(
            redis_enabled=True, kafka_publish_enabled=False, redis_batch_writes=False
        )
        mock_repo = AsyncMock(spec=RedisMarketStateRepository)
        proc = StreamProcessor(config=cfg, redis_repo=mock_repo)

        ev = self._make_event("AAPL", "150.00", 1)
        res = await proc._process_single_record(ev.to_kafka_payload(), b"AAPL")

        assert res.status == ProcessingStatus.PROCESSED
        assert mock_repo.set_market_state.call_count == 1
        called_state = mock_repo.set_market_state.call_args[0][0]
        assert called_state.symbol == "AAPL"
        assert called_state.price == Decimal("150.00")
        assert called_state.change_pct is None

    @pytest.mark.asyncio
    async def test_second_event_updates_redis_with_change_pct(self) -> None:
        cfg = ProcessorConfig(
            redis_enabled=True, kafka_publish_enabled=False, redis_batch_writes=False
        )
        mock_repo = AsyncMock(spec=RedisMarketStateRepository)
        proc = StreamProcessor(config=cfg, redis_repo=mock_repo)

        ev1 = self._make_event("AAPL", "100.00", 1)
        await proc._process_single_record(ev1.to_kafka_payload(), b"AAPL")

        ev2 = self._make_event("AAPL", "105.00", 2)
        res2 = await proc._process_single_record(ev2.to_kafka_payload(), b"AAPL")

        assert res2.status == ProcessingStatus.PROCESSED
        assert mock_repo.set_market_state.call_count == 2
        latest_state = mock_repo.set_market_state.call_args[0][0]
        assert latest_state.price == Decimal("105.00")
        assert latest_state.change_pct == Decimal("5.0000")

    @pytest.mark.asyncio
    async def test_duplicate_event_does_not_update_redis(self) -> None:
        cfg = ProcessorConfig(
            redis_enabled=True, kafka_publish_enabled=False, redis_batch_writes=False
        )
        mock_repo = AsyncMock(spec=RedisMarketStateRepository)
        proc = StreamProcessor(config=cfg, redis_repo=mock_repo)

        ev = self._make_event("AAPL", "100.00", 1, event_id="evt-dup")
        await proc._process_single_record(ev.to_kafka_payload(), b"AAPL")
        assert mock_repo.set_market_state.call_count == 1

        # Send duplicate
        res_dup = await proc._process_single_record(ev.to_kafka_payload(), b"AAPL")
        assert res_dup.status == ProcessingStatus.DUPLICATE
        # Redis should NOT have been called a second time
        assert mock_repo.set_market_state.call_count == 1

    @pytest.mark.asyncio
    async def test_out_of_order_event_does_not_update_redis(self) -> None:
        cfg = ProcessorConfig(
            redis_enabled=True, kafka_publish_enabled=False, redis_batch_writes=False
        )
        mock_repo = AsyncMock(spec=RedisMarketStateRepository)
        proc = StreamProcessor(config=cfg, redis_repo=mock_repo)

        ev2 = self._make_event("AAPL", "102.00", 2)
        await proc._process_single_record(ev2.to_kafka_payload(), b"AAPL")
        assert mock_repo.set_market_state.call_count == 1

        # Send out-of-order sequence 1
        ev1 = self._make_event("AAPL", "100.00", 1)
        res_ooo = await proc._process_single_record(ev1.to_kafka_payload(), b"AAPL")
        assert res_ooo.status == ProcessingStatus.OUT_OF_ORDER
        # Redis should NOT have been updated with out-of-order event
        assert mock_repo.set_market_state.call_count == 1

    @pytest.mark.asyncio
    async def test_invalid_payload_does_not_update_redis(self) -> None:
        cfg = ProcessorConfig(
            redis_enabled=True, kafka_publish_enabled=False, redis_batch_writes=False
        )
        mock_repo = AsyncMock(spec=RedisMarketStateRepository)
        proc = StreamProcessor(config=cfg, redis_repo=mock_repo)

        res = await proc._process_single_record(b"invalid json payload", b"AAPL")
        assert res.status == ProcessingStatus.INVALID_PAYLOAD
        assert mock_repo.set_market_state.call_count == 0

    @pytest.mark.asyncio
    async def test_redis_failure_does_not_crash_processor(self) -> None:
        cfg = ProcessorConfig(
            redis_enabled=True, kafka_publish_enabled=False, redis_batch_writes=False
        )
        mock_repo = AsyncMock(spec=RedisMarketStateRepository)
        mock_repo.set_market_state.side_effect = ConnectionError("Redis host unreachable")
        proc = StreamProcessor(config=cfg, redis_repo=mock_repo)

        ev = self._make_event("AAPL", "100.00", 1)
        # Should not raise exception
        res = await proc._process_single_record(ev.to_kafka_payload(), b"AAPL")

        assert res.status == ProcessingStatus.PROCESSED
        assert proc.metrics.events_processed == 1
        assert proc.metrics.redis_errors == 1

        # Symbol state in-memory is preserved despite Redis error
        sym_state = proc.state_store.get_symbol_state("AAPL")
        assert sym_state is not None
        assert sym_state.last_price == Decimal("100.00")
