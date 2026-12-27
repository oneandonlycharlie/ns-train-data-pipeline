"""Logging utilities for ns_delay (Tier 1 live execution logs per ADR-0002).

Dependency rule: this module may import ONLY Python standard library modules
and ns_delay.utils. Never import from config, ingestion, transform, quality,
or entrypoints.
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any, TextIO

DEFAULT_LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
DEFAULT_DATE_FORMAT = "%Y-%m-%dT%H:%M:%S%z"

_VALID_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})
_MANAGED_HANDLER_ATTR = "_ns_delay_managed"

# Standard LogRecord attribute names excluded when capturing structured extras.
_STANDARD_RECORD_ATTRS = frozenset(
    logging.LogRecord(
        name="",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg="",
        args=(),
        exc_info=None,
    ).__dict__.keys()
) | {"message", "asctime"}


class JsonLogFormatter(logging.Formatter):
    """Single-line JSON formatter for structured logs in Databricks and CI."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        extras = {
            key: value
            for key, value in record.__dict__.items()
            if key not in _STANDARD_RECORD_ATTRS and not key.startswith("_")
        }
        if extras:
            payload["extra"] = extras

        return json.dumps(payload, default=str, ensure_ascii=False)


class _FlushingStreamHandler(logging.StreamHandler):  # type: ignore[type-arg]
    """StreamHandler that flushes immediately on every emit for live Notebook logs."""

    def emit(self, record: logging.LogRecord) -> None:
        super().emit(record)
        self.flush()


def _parse_level(level: str) -> int:
    normalized = level.strip().upper()
    if normalized not in _VALID_LEVELS:
        valid = ", ".join(sorted(_VALID_LEVELS))
        raise ValueError(f"Unsupported log level '{level}'. Expected one of: {valid}")
    return getattr(logging, normalized)


def setup_logging(
    level: str = "INFO",
    *,
    json_format: bool = False,
    stream: TextIO | None = None,
    logger_name: str | None = None,
) -> logging.Logger:
    """Configure live stdout logging idempotently for ns_delay.

    Args:
        level: Standard Python log level name (DEBUG, INFO, WARNING, ERROR, CRITICAL).
        json_format: When True, emit single-line JSON records; otherwise human-readable text.
        stream: Output stream (defaults to ``sys.stdout`` for Databricks Notebook visibility).
        logger_name: Target logger name. Defaults to the root logger when omitted.

    Returns:
        The configured :class:`logging.Logger`.
    """
    numeric_level = _parse_level(level)
    target_logger = logging.getLogger(logger_name)
    target_logger.setLevel(numeric_level)

    # Remove previously attached ns_delay-managed handlers so repeated calls stay idempotent.
    for existing in list(target_logger.handlers):
        if getattr(existing, _MANAGED_HANDLER_ATTR, False):
            target_logger.removeHandler(existing)

    handler = _FlushingStreamHandler(stream or sys.stdout)
    handler.setLevel(numeric_level)
    setattr(handler, _MANAGED_HANDLER_ATTR, True)

    if json_format:
        handler.setFormatter(JsonLogFormatter())
    else:
        handler.setFormatter(logging.Formatter(DEFAULT_LOG_FORMAT, datefmt=DEFAULT_DATE_FORMAT))

    target_logger.addHandler(handler)
    return target_logger


def get_logger(name: str) -> logging.Logger:
    """Return a module or component logger by name."""
    return logging.getLogger(name)
