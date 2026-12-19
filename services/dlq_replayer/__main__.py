"""DLQ replayer CLI.

Usage::

    python -m services.dlq_replayer list [--error-type INVALID_PRICE] [--limit 20]
    python -m services.dlq_replayer inspect --event-id <ID>
    python -m services.dlq_replayer inspect --partition 3 --offset 1839
    python -m services.dlq_replayer replay --event-id <ID> [--patch '{"price": "1.5"}'] [--dry-run]
    python -m services.dlq_replayer replay --dlq-id <ID>

Configuration: ``KAFKA_BOOTSTRAP_SERVERS`` (default ``localhost:9092``),
``KAFKA_TOPIC_DLQ`` (``market.dlq``) and ``KAFKA_TOPIC_TICKS`` (``market.ticks``).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
from typing import Any

from services.dlq_replayer.replayer import (
    DLQRecord,
    DLQReplayer,
    ReplayError,
    find_records,
    read_dlq,
)


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m services.dlq_replayer", description=__doc__)
    p.add_argument(
        "--bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        help="Kafka bootstrap servers",
    )
    p.add_argument("--dlq-topic", default=os.getenv("KAFKA_TOPIC_DLQ", "market.dlq"))
    p.add_argument("--ticks-topic", default=os.getenv("KAFKA_TOPIC_TICKS", "market.ticks"))
    sub = p.add_subparsers(dest="command", required=True)

    ls = sub.add_parser("list", help="List DLQ records")
    ls.add_argument("--error-type", help="Filter by error type, e.g. INVALID_PRICE")
    ls.add_argument("--limit", type=int, default=50)
    ls.add_argument("--json", action="store_true", help="Emit JSON lines")

    for name in ("inspect", "replay"):
        sp = sub.add_parser(name, help=f"{name.capitalize()} a DLQ record")
        sp.add_argument("--event-id")
        sp.add_argument("--dlq-id")
        sp.add_argument("--topic", dest="original_topic", help="Original topic")
        sp.add_argument("--partition", type=int, help="Original partition")
        sp.add_argument("--offset", type=int, help="Original offset")
        if name == "replay":
            sp.add_argument("--patch", help="JSON object merged into the payload before replay")
            sp.add_argument("--dry-run", action="store_true")
            sp.add_argument("--all", action="store_true", help="Replay every match")
    return p


def _select(records: list[DLQRecord], args: argparse.Namespace) -> list[DLQRecord]:
    if not any(
        v is not None
        for v in (args.event_id, args.dlq_id, args.partition, args.offset, args.original_topic)
    ):
        raise SystemExit("Specify --event-id, --dlq-id and/or --partition/--offset.")
    return find_records(
        records,
        event_id=args.event_id,
        dlq_id=args.dlq_id,
        original_partition=args.partition,
        original_offset=args.offset,
        original_topic=args.original_topic,
    )


def _summary(r: DLQRecord) -> dict[str, Any]:
    e = r.event
    return {
        "dlq_id": e.dlq_id,
        "event_id": e.event_id,
        "error_type": e.error_type.value,
        "source": e.source,
        "original": f"{e.original_topic}[{e.original_partition}]@{e.original_offset}",
        "failed_at": e.failed_at.isoformat().replace("+00:00", "Z"),
        "retry_count": e.retry_count,
        "message": e.error_message.splitlines()[0][:120],
    }


async def _run(args: argparse.Namespace) -> int:
    records = await read_dlq(args.bootstrap, args.dlq_topic)

    if args.command == "list":
        if args.error_type:
            records = [r for r in records if r.event.error_type.value == args.error_type.upper()]
        shown = records[-args.limit :] if args.limit > 0 else records
        if args.json:
            for r in shown:
                print(json.dumps(_summary(r)))
        else:
            print(f"{len(records)} DLQ record(s) in {args.dlq_topic}; showing {len(shown)}")
            for r in shown:
                s = _summary(r)
                print(
                    f"{s['failed_at']}  {s['error_type']:<24} event_id={s['event_id']}  "
                    f"dlq_id={s['dlq_id']}  {s['original']}  {s['message']}"
                )
        return 0

    matches = _select(records, args)
    if not matches:
        print("No matching DLQ record.", file=sys.stderr)
        return 1

    if args.command == "inspect":
        for r in matches:
            doc = json.loads(r.event.to_kafka_payload())
            doc["_dlq_position"] = f"{args.dlq_topic}[{r.partition}]@{r.offset}"
            print(json.dumps(doc, indent=2))
        return 0

    if len(matches) > 1 and not args.all:
        print(
            f"{len(matches)} records match; narrow the selection or pass --all.",
            file=sys.stderr,
        )
        return 1
    patch = json.loads(args.patch) if args.patch else None
    if patch is not None and not isinstance(patch, dict):
        print("--patch must be a JSON object.", file=sys.stderr)
        return 2
    replayer = DLQReplayer(args.bootstrap, args.ticks_topic)
    failures = 0
    for r in matches:
        try:
            value = await replayer.replay(r, patch=patch, dry_run=args.dry_run)
            verb = "Would replay" if args.dry_run else "Replayed"
            print(f"{verb} dlq_id={r.event.dlq_id} -> {args.ticks_topic}: {value.decode()}")
        except ReplayError as exc:
            failures += 1
            print(f"Cannot replay dlq_id={r.event.dlq_id}: {exc}", file=sys.stderr)
    return 1 if failures else 0


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
    )
    args = _parser().parse_args(argv)
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
