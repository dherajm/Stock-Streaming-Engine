"""Entry point for the market simulator.

Usage::

    python -m simulator
    python -m simulator --help

All configuration is via environment variables (see ``simulator.config``).
"""

from __future__ import annotations

import asyncio
import logging
import sys

from simulator.config import get_config
from simulator.server import run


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
        "Starting market simulator — symbols=%s, rate=%.1f eps, port=%d",
        config.symbols,
        config.events_per_second,
        config.port,
    )
    try:
        asyncio.run(run(config))
    except KeyboardInterrupt:
        logger.info("Simulator stopped by user.")
        sys.exit(0)


if __name__ == "__main__":
    main()
