"""Unit tests for Tier 1 live execution logging (src/ns_delay/utils/logging.py)."""

from __future__ import annotations

import io
import json
import logging

import pytest

from ns_delay.utils import JsonLogFormatter, get_logger, setup_logging


class _TrackingStream(io.StringIO):
    """In-memory text stream that tracks flush calls."""

    def __init__(self) -> None:
        super().__init__()
        self.flush_count = 0

    def flush(self) -> None:
        self.flush_count += 1
        super().flush()


def test_setup_logging_plain_text_and_flushes() -> None:
    stream = _TrackingStream()
    logger_name = "ns_delay.test.plain"
    logger = setup_logging(level="DEBUG", json_format=False, stream=stream, logger_name=logger_name)
    logger.propagate = False

    logger.debug("hello %s", "world")

    output = stream.getvalue()
    assert "DEBUG" in output
    assert logger_name in output
    assert "hello world" in output
    assert stream.flush_count >= 1


def test_setup_logging_is_idempotent_without_duplicate_handlers() -> None:
    stream_first = io.StringIO()
    stream_second = io.StringIO()
    logger_name = "ns_delay.test.idempotent"

    logger = setup_logging(level="INFO", stream=stream_first, logger_name=logger_name)
    logger.propagate = False
    setup_logging(level="DEBUG", stream=stream_second, logger_name=logger_name)

    logger.info("single emission")

    assert stream_first.getvalue() == ""
    lines = [line for line in stream_second.getvalue().splitlines() if line.strip()]
    assert len(lines) == 1
    assert "single emission" in lines[0]


def test_setup_logging_json_format_with_extras_and_exception() -> None:
    stream = io.StringIO()
    logger_name = "ns_delay.test.json"
    logger = setup_logging(level="INFO", json_format=True, stream=stream, logger_name=logger_name)
    logger.propagate = False

    logger.info("job started", extra={"job": "smoke_test", "env": "dev"})
    try:
        raise RuntimeError("simulated failure")
    except RuntimeError:
        logger.exception("boom")

    lines = [line for line in stream.getvalue().splitlines() if line.strip()]
    assert len(lines) == 2

    first = json.loads(lines[0])
    assert first["level"] == "INFO"
    assert first["logger"] == logger_name
    assert first["message"] == "job started"
    assert first["extra"] == {"job": "smoke_test", "env": "dev"}
    assert "timestamp" in first

    second = json.loads(lines[1])
    assert second["level"] == "ERROR"
    assert second["message"] == "boom"
    assert "RuntimeError: simulated failure" in second["exception"]


def test_setup_logging_rejects_invalid_level() -> None:
    with pytest.raises(ValueError, match="Unsupported log level"):
        setup_logging(level="VERBOSE", logger_name="ns_delay.test.invalid")


def test_get_logger_returns_named_logger() -> None:
    logger = get_logger("ns_delay.test.named")
    assert isinstance(logger, logging.Logger)
    assert logger.name == "ns_delay.test.named"


def test_json_formatter_direct_usage() -> None:
    formatter = JsonLogFormatter()
    record = logging.LogRecord(
        name="ns_delay.direct",
        level=logging.WARNING,
        pathname=__file__,
        lineno=1,
        msg="check %d",
        args=(42,),
        exc_info=None,
    )
    parsed = json.loads(formatter.format(record))
    assert parsed["level"] == "WARNING"
    assert parsed["message"] == "check 42"
