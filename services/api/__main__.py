"""Run the API service: ``python -m services.api``."""

from __future__ import annotations

import logging

import uvicorn

from services.api.app import create_app
from services.api.config import get_config


def main() -> None:
    config = get_config()
    logging.basicConfig(
        level=getattr(logging, config.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    uvicorn.run(
        create_app(config),
        host=config.host,
        port=config.port,
        log_level=config.log_level.lower(),
        ws_max_size=config.max_message_bytes * 4,
    )


if __name__ == "__main__":
    main()
