"""Unit tests for the DLQ replayer (Stage 10)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from services.dlq_replayer.__main__ import _parser
from services.dlq_replayer.replayer import (
    DLQRecord,
    DLQReplayer,
    ReplayError,
    build_replay_payload,
    find_records,
)
from shared.models import DLQErrorType, DLQEvent, MarketEvent
from tests.unit.test_signals_and_dlq import FakePublisher

NOW = datetime(2026, 9, 4, 12, 0, tzinfo=UTC)


def _valid_payload(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "schema_version": 1,
        "event_id": "evt-1",
        "symbol": "AAPL",
        "exchange": "SIM",
        "event_type": "TRADE",
        "price": "228.42",
        "quantity": "100",
        "event_time": "2026-09-04T04:25:31.123456Z",
        "ingest_time": "2026-09-04T04:25:31.124000Z",
        "provider_sequence": 7,
        "source": "simulator",
    }
    base.update(overrides)
    return base


def _dlq(payload: dict[str, object] | str, **kw: object) -> DLQEvent:
    fields: dict[str, object] = {
        "event_id": "evt-1",
        "original_topic": "market.ticks",
        "original_partition": 3,
        "original_offset": 42,
        "error_type": DLQErrorType.INVALID_PRICE,
        "error_message": "price must be > 0",
        "retry_count": 1,
        "failed_at": NOW,
        "source": "stream-processor",
        "original_payload": payload,
    }
    fields.update(kw)
    return DLQEvent.model_validate(fields)


class TestBuildReplayPayload:
    def test_patch_repairs_invalid_event(self) -> None:
        dlq = _dlq(_valid_payload(price="-1"))
        symbol, value = build_replay_payload(dlq, {"price": "229.00"}, NOW)
        ev = MarketEvent.from_kafka_payload(value)
        assert symbol == "AAPL"
        assert str(ev.price) == "229.00"
        assert ev.event_id == "evt-1"  # identity preserved for dedup

    def test_unrepaired_event_is_refused(self) -> None:
        with pytest.raises(ReplayError):
            build_replay_payload(_dlq(_valid_payload(price="-1")))

    def test_gateway_origin_gets_ingest_time(self) -> None:
        payload = _valid_payload()
        del payload["ingest_time"]
        _, value = build_replay_payload(_dlq(payload, original_topic="feed.websocket"), None, NOW)
        assert MarketEvent.from_kafka_payload(value).ingest_time == NOW

    def test_string_payload_that_is_json(self) -> None:
        _, value = build_replay_payload(_dlq(json.dumps(_valid_payload())), None, NOW)
        assert MarketEvent.from_kafka_payload(value).symbol == "AAPL"

    def test_non_json_string_requires_full_patch(self) -> None:
        dlq = _dlq("{{corrupt", error_type=DLQErrorType.SCHEMA_VALIDATION)
        with pytest.raises(ReplayError):
            build_replay_payload(dlq)
        _, value = build_replay_payload(dlq, _valid_payload(), NOW)
        assert MarketEvent.from_kafka_payload(value).price is not None

    def test_non_object_payload_rejected(self) -> None:
        with pytest.raises(ReplayError):
            build_replay_payload(_dlq("[1, 2, 3]"))


class TestFindRecords:
    def _records(self) -> list[DLQRecord]:
        return [
            DLQRecord(_dlq(_valid_payload(), event_id="a", original_offset=1), 0, 10),
            DLQRecord(_dlq(_valid_payload(), event_id="b", original_offset=2), 1, 11),
            DLQRecord(
                _dlq(_valid_payload(), event_id="c", original_partition=5, original_offset=2), 2, 12
            ),
        ]

    def test_by_event_id(self) -> None:
        assert [r.event.event_id for r in find_records(self._records(), event_id="b")] == ["b"]

    def test_by_original_location(self) -> None:
        found = find_records(self._records(), original_partition=5, original_offset=2)
        assert [r.event.event_id for r in found] == ["c"]

    def test_by_dlq_id(self) -> None:
        recs = self._records()
        assert find_records(recs, dlq_id=recs[0].event.dlq_id) == [recs[0]]

    def test_no_match(self) -> None:
        assert find_records(self._records(), event_id="zzz") == []


class TestReplayer:
    async def test_replay_publishes_to_ticks_with_symbol_key(self) -> None:
        pub = FakePublisher()
        replayer = DLQReplayer("unused:9092", publisher=pub, clock=lambda: NOW)
        rec = DLQRecord(_dlq(_valid_payload(price="0")), 0, 0)
        await replayer.replay(rec, patch={"price": "1.5"})
        assert len(pub.on("market.ticks")) == 1
        key, value = pub.on("market.ticks")[0]
        assert key == b"AAPL"
        assert str(MarketEvent.from_kafka_payload(value).price) == "1.5"

    async def test_dry_run_publishes_nothing(self) -> None:
        pub = FakePublisher()
        replayer = DLQReplayer("unused:9092", publisher=pub)
        await replayer.replay(DLQRecord(_dlq(_valid_payload()), 0, 0), dry_run=True)
        assert pub.sent == []


class TestCli:
    def test_commands_parse(self) -> None:
        p = _parser()
        assert p.parse_args(["list"]).command == "list"
        a = p.parse_args(["inspect", "--event-id", "x"])
        assert a.command == "inspect" and a.event_id == "x"
        r = p.parse_args(["replay", "--partition", "3", "--offset", "9", "--dry-run"])
        assert r.partition == 3 and r.offset == 9 and r.dry_run is True
