"""CLI entry point for the Feed Gateway service.

Usage::

    python -m services.feed_gateway
"""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
from typing import Any

from services.feed_gateway.config import get_config
from services.feed_gateway.gateway import FeedGateway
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
        "Starting Feed Gateway: upstream=%s, kafka=%s, topic=%s, symbols=%s",
        config.ws_url,
        config.kafka_bootstrap_servers,
        config.kafka_topic,
        config.symbols or "ALL",
    )

    if config.metrics_enabled:
        start_metrics_server(config.metrics_port)

    gateway = FeedGateway(config)

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def _shutdown_handler(*_: Any) -> None:
        logger.info("Shutdown signal received.")
        loop.create_task(gateway.stop())

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _shutdown_handler)
        except NotImplementedError:
            # On platforms where add_signal_handler isn't supported (e.g. Windows)
            pass

    try:
        loop.run_until_complete(gateway.run())
    except KeyboardInterrupt:
        logger.info("Interrupted by user, shutting down...")
        loop.run_until_complete(gateway.stop())
    finally:
        loop.close()
        logger.info("Feed Gateway exited cleanly.")
        sys.exit(0)


if __name__ == "__main__":
    main()
