#!/usr/bin/env python3
"""Create the platform's Kafka topics if they are missing.

Docker Compose provisions topics with its ``kafka-init`` job; this script does
the same for a natively installed broker::

    python scripts/create_topics.py

Honours ``KAFKA_BOOTSTRAP_SERVERS`` (default ``localhost:9092``) and
``KAFKA_PARTITIONS`` (default 6).
"""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from shared.kafka import ensure_topics, topic_partitions  # noqa: E402

TOPICS = ["market.ticks", "market.signals", "market.dlq"]


async def main() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    partitions = int(os.getenv("KAFKA_PARTITIONS", "6"))
    created = await ensure_topics(bootstrap, TOPICS, partitions)
    for topic in TOPICS:
        state = "created" if topic in created else "exists"
        parts = await topic_partitions(bootstrap, topic)
        print(f"{topic:16s} {state:8s} partitions={len(parts)}")


if __name__ == "__main__":
    asyncio.run(main())
