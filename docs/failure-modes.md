# Failure Modes

How each component behaves when something goes wrong, how the failure becomes
visible, and how it was verified. "Verified" means an automated test or a
documented manual run exists; anything else is labelled as **not verified**.

Delivery semantics are **at-least-once** end to end from Kafka onwards
(ADR-004). Exactly-once is not claimed.

---

## Summary

| Failure | Behaviour | Visible through | Verified by |
|---|---|---|---|
| WebSocket feed disconnects | Gateway reconnects with bounded exponential backoff + jitter and resubscribes | `gateway_reconnects_total`, `gateway_upstream_connected` | `tests/integration/test_feed_gateway_e2e.py`, `tests/unit/test_feed_gateway.py` |
| Malformed / invalid message at the gateway | Dropped from the main stream, published to `market.dlq` with `original_topic=feed.websocket`; ingestion continues | `gateway_validation_errors_total`, `gateway_dlq_events_total` | `tests/unit/test_feed_gateway.py::TestGatewayDLQ`, `tests/integration/test_pipeline_e2e.py` |
| Gateway cannot publish a DLQ record | Logged and counted; ingestion never blocks on the DLQ | `gateway_dlq_publish_errors_total` | `tests/unit/test_feed_gateway.py::TestGatewayDLQ` |
| Kafka briefly unavailable (gateway side) | aiokafka retries internally until its request timeout; failed deliveries are logged and counted. Events that cannot be delivered are lost because the WebSocket feed has no replay | `gateway_kafka_delivery_errors_total` | Unit tests of the delivery callback; **outage not verified end to end** |
| Invalid record in `market.ticks` | Routed to `market.dlq` (`retry_count=1`, error type from validation); processing continues with the next record | `processor_dlq_events_total`, `processor_invalid_events_total` | `tests/unit/test_signals_and_dlq.py`, `tests/integration/test_pipeline_e2e.py` |
| Unexpected exception while processing a valid event | Retried up to `PROCESSOR_MAX_PROCESSING_ATTEMPTS` (default 3) with backoff, then routed to `market.dlq` as `PROCESSING_ERROR`; the partition is not blocked | `processor_processing_errors_total`, `processor_dlq_events_total` | `tests/unit/test_signals_and_dlq.py` |
| Processor cannot publish to the DLQ | The exception surfaces and the processor stops **without committing** that offset, so the record is re-delivered on restart (never silently lost) | process exit, logs | `tests/unit/test_signals_and_dlq.py` |
| Processor crash (SIGKILL) | Uncommitted offsets are re-delivered to the restarted member; in-memory statistics are rebuilt from re-delivered events | consumer lag, `processor_events_processed_total` | `tests/integration/test_failure_modes.py::test_processor_crash_resumes_with_at_least_once_delivery` |
| Duplicate events | Detected by `event_id` (bounded per-symbol history, ADR-016) and ignored; state not advanced | `processor_duplicates_total` | unit + `tests/integration/test_stream_processor_e2e.py` |
| Out-of-order events | Detected by `provider_sequence`; recorded, latest state not regressed | `processor_out_of_order_total` | unit + integration |
| Redis outage | Processor keeps consuming and committing; write failures are logged and counted; the next successful write refreshes the view. API returns `503 STATE_UNAVAILABLE`, `/ready` reports `redis: false` | `processor_redis_errors_total`, `api_redis_errors_total`, `/ready` | `tests/integration/test_failure_modes.py::test_redis_outage_is_observable_and_recovers`, `tests/unit/test_api.py` |
| Traffic burst | Kafka absorbs the burst; the processor catches up at its maximum rate | `processor_consumer_lag` | `tests/integration/test_failure_modes.py::test_burst_builds_lag_then_catches_up`, `docs/performance.md` |
| API signals consumer loses Kafka | Retries with bounded backoff; REST endpoints keep serving Redis state; `/ready` reports `signals_consumer: false` | `/ready`, logs | `tests/unit/test_api.py` (state reporting); **outage not verified end to end** |
| Slow WebSocket client | Dropped after `API_SEND_TIMEOUT_SECONDS` so it cannot stall broadcasts to others | `api_ws_slow_client_disconnects_total`, logs | `tests/unit/test_api.py::TestSlowClient` |
| Bad client WebSocket message | Error frame (`INVALID_JSON`, `INVALID_MESSAGE`, `UNKNOWN_ACTION`, `INVALID_SUBSCRIPTION`, `SUBSCRIPTION_LIMIT`, `MESSAGE_TOO_LARGE`); connection stays open | error frames | `tests/unit/test_api.py` |
| Frontend loses the API WebSocket | Reconnects with exponential backoff and resubscribes; connection indicator shows state | UI indicator | `frontend/src/lib/store.test.ts` (state), manual browser check |

---

## Details

### Processor crash and restart

Offsets are committed manually, only after the processor has (a) materialized
the batch to Redis (batched mode flushes first) and (b) flushed pending Kafka
publishes (ADR-004, ADR-016, ADR-021). A crash between processing and commit
causes re-delivery, never loss.

The restarted member must wait for the group coordinator to expire the dead
member's session before partitions are reassigned. Measured catch-up:
7.1–13.2 s after restart, dominated by that session timeout.

Because rolling statistics live in memory, a restarted processor starts with
empty windows and rebuilds them from re-delivered events. Events that were
committed before the crash are not replayed, so after a restart the window
contains only post-commit events until it refills
(`PROCESSOR_STAT_MIN_OBSERVATIONS`, default 30). No signals are emitted until
the window is warm again. This is a known limitation (see below).

### Redis outage

Redis is a materialized view (ADR-002, ADR-017). During an outage:

- the processor logs `Failed to materialize state to Redis ...`, increments
  `processor_redis_errors_total`, and keeps consuming and committing;
- signals are still published to `market.signals` (Kafka is the backbone), so
  live WebSocket clients still receive them;
- the API returns `503 {"code": "STATE_UNAVAILABLE"}` for state endpoints and
  `/ready` returns 503.

After Redis returns, each symbol's state is refreshed by its next event. State
written during the outage is lost from Redis but not from Kafka; a full
rebuild can be done by replaying `market.ticks` with a new consumer group
from `earliest`.

### DLQ and replay

DLQ records carry the original payload, error type and message, original
topic / partition / offset, and retry count (`docs/event-schema.md`).
`python -m services.dlq_replayer` lists, inspects and replays them:

```bash
python -m services.dlq_replayer list --error-type VALIDATION_ERROR
python -m services.dlq_replayer inspect --event-id <id>
python -m services.dlq_replayer replay --event-id <id> --patch '{"price": "101.25"}' --dry-run
python -m services.dlq_replayer replay --event-id <id> --patch '{"price": "101.25"}'
```

Replay re-validates the (patched) payload as a `MarketEvent` and refuses to
send it if it is still invalid. Replayed events go back to `market.ticks` with
`key = symbol` (ADR-010), so they follow the normal path, including duplicate
detection.

---

## Known limitations

- **Gateway is not durable.** The WebSocket feed cannot replay, so events that
  arrive while Kafka is unreachable for longer than the producer's retry window
  are lost. Mitigation would be a local spill buffer; not implemented.
- **Signal publish vs. commit.** Signals are published asynchronously and
  flushed before each commit. A delivery that fails during that flush is logged
  and counted (`processor_kafka_publish_errors_total`), but the offset is still
  committed, so that signal is missing from `market.signals` (Redis still
  holds it).
- **In-memory statistics.** Rolling windows are not checkpointed. After a
  restart they are rebuilt only from re-delivered, uncommitted events.
- **Single broker, RF=1** in the local setup: a broker failure stops the
  pipeline until it restarts. Production would need RF ≥ 3 and
  `min.insync.replicas=2`.
- Kafka outages for the processor and API were not injected in automated tests.
