"""CLI entry point for the Stream Processor service.

Usage::

    python -m services.stream_processor
"""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
from typing import Any

from services.stream_processor.config import get_config
from services.stream_processor.processor import StreamProcessor
from shared.observability import start_metrics_server


def _configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )


def main() -> None:
    config = get_config()
    _configure_logging(config.log_level)
    logger = logging.getLogger(__name__)

    logger.info(
        "Starting Stream Processor: bootstrap=%s, topic=%s, group=%s",
        config.kafka_bootstrap_servers,
        config.kafka_topic,
        config.consumer_group,
    )

    if config.metrics_enabled:
        start_metrics_server(config.metrics_port)

    processor = StreamProcessor(config)

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def _shutdown_handler(*_: Any) -> None:
        logger.info("Shutdown signal received.")
        loop.create_task(processor.stop())

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _shutdown_handler)
        except NotImplementedError:
            pass

    try:
        loop.run_until_complete(processor.run())
    except KeyboardInterrupt:
        logger.info("Interrupted by user, shutting down...")
        loop.run_until_complete(processor.stop())
    finally:
        loop.close()
        logger.info("Stream Processor exited cleanly.")
        sys.exit(0)


if __name__ == "__main__":
    main()
