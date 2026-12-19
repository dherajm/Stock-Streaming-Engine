"""Read-only REST + WebSocket API over the Redis materialized view."""

from services.api.app import create_app
from services.api.config import ApiConfig, get_config

__all__ = ["ApiConfig", "create_app", "get_config"]
