"""Structured console logging shared by the streaming services."""

import json
import logging
from datetime import UTC, datetime

LOGGER = logging.getLogger("telemetry")


class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return json.dumps({
            "timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "event": record.getMessage(),
            **getattr(record, "details", {}),
        })


def configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonLogFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler])


def log_event(level: int, event: str, **details: object) -> None:
    LOGGER.log(level, event, extra={"details": details})
