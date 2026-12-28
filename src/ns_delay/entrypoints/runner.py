"""Shared entrypoint runner used by the thin Databricks launcher notebook.

Implements ADR-0002 execution semantics in one testable package module:
- Configures Tier 1 live stdout logging from AppConfig
- Dynamically resolves a validated entrypoint under ``ns_delay.entrypoints.*``
- Persists a single Tier 2 summary row to ``ops.run_log`` (when Spark or a writer is provided)
- Enforces fail-loud error propagation so Databricks marks failed tasks FAILED
"""

from __future__ import annotations

import importlib
import json
import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from ns_delay.config import AppConfig
from ns_delay.entrypoints.base import EntrypointModule, RunResult, RunStatus
from ns_delay.entrypoints.run_log import truncate_error_message, write_run_log
from ns_delay.utils.logging import get_logger, setup_logging

logger = get_logger(__name__)

ALLOWED_ENTRYPOINT_PREFIX = "ns_delay.entrypoints."
_SHORT_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_DISALLOWED_ENTRYPOINTS = frozenset({"base", "run_log", "runner"})

RunLogWriter = Callable[[Any, AppConfig, RunResult], Any]


class EntrypointError(RuntimeError):
    """Base error raised for entrypoint resolution or execution failures."""


class EntrypointFailedError(EntrypointError):
    """Raised when an entrypoint explicitly returns RunStatus.FAILED."""

    def __init__(self, result: RunResult) -> None:
        self.result = result
        super().__init__(
            f"Entrypoint '{result.job}' failed (run_id={result.run_id}): "
            f"{result.error_message or 'no error message provided'}"
        )


def resolve_entrypoint_module_name(entrypoint_name: str) -> str:
    """Normalize and validate an entrypoint name into a module under ns_delay.entrypoints."""
    cleaned = entrypoint_name.strip()
    if not cleaned:
        raise EntrypointError("Entrypoint name must not be empty")

    if "." in cleaned:
        if not cleaned.startswith(ALLOWED_ENTRYPOINT_PREFIX):
            raise EntrypointError(
                f"Entrypoint '{cleaned}' must live under '{ALLOWED_ENTRYPOINT_PREFIX}'"
            )
        leaf = cleaned.removeprefix(ALLOWED_ENTRYPOINT_PREFIX)
    else:
        leaf = cleaned

    if not _SHORT_NAME_RE.match(leaf) or leaf in _DISALLOWED_ENTRYPOINTS:
        raise EntrypointError(f"Invalid entrypoint module name: '{entrypoint_name}'")

    return f"{ALLOWED_ENTRYPOINT_PREFIX}{leaf}"


def resolve_entrypoint(entrypoint_name: str) -> EntrypointModule:
    """Import and validate an entrypoint module implementing run(config) -> RunResult."""
    module_name = resolve_entrypoint_module_name(entrypoint_name)
    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        raise EntrypointError(f"Entrypoint module not found: '{module_name}'") from exc

    if not isinstance(module, EntrypointModule):
        raise EntrypointError(
            f"Module '{module_name}' does not expose a callable run(config: AppConfig) -> RunResult"
        )
    return module


def parse_params_json(raw_params: str | None) -> dict[str, Any]:
    """Parse an optional JSON object string passed via Databricks Job widgets."""
    if raw_params is None or not raw_params.strip():
        return {}
    try:
        parsed = json.loads(raw_params)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid params_json parameter: {exc}") from exc

    if not isinstance(parsed, dict):
        raise ValueError(
            f"params_json must decode to a JSON object, got {type(parsed).__name__}"
        )
    return parsed


def resolve_bundle_root(
    explicit_root: str | None = None,
    start_dir: Path | None = None,
) -> Path:
    """Locate the synced repository/bundle root containing ``src/ns_delay``."""
    if explicit_root and explicit_root.strip():
        candidate = Path(explicit_root.strip()).resolve()
        if (candidate / "src" / "ns_delay").is_dir():
            return candidate
        raise FileNotFoundError(
            f"Configured bundle_root '{candidate}' does not contain 'src/ns_delay'"
        )

    origin = (start_dir or Path.cwd()).resolve()
    for directory in (origin, *origin.parents):
        if (directory / "src" / "ns_delay").is_dir():
            return directory

    raise FileNotFoundError(
        f"Could not locate repository root containing 'src/ns_delay' starting from '{origin}'"
    )


def _persist_run_log_safely(
    *,
    writer: RunLogWriter | None,
    spark: Any,
    config: AppConfig,
    result: RunResult,
    suppress_errors: bool,
) -> None:
    if writer is None and spark is None:
        logger.debug("No SparkSession or run_log_writer supplied; skipping ops.run_log write.")
        return

    active_writer = writer or write_run_log
    try:
        active_writer(spark, config, result)
    except Exception:
        if suppress_errors:
            logger.exception(
                "Failed to persist failure record to ops.run_log (run_id=%s); "
                "preserving original exception.",
                result.run_id,
            )
        else:
            raise


def execute_entrypoint(
    entrypoint_name: str,
    config: AppConfig,
    *,
    params: Mapping[str, Any] | None = None,
    spark: Any = None,
    run_log_writer: RunLogWriter | None = None,
) -> RunResult:
    """Run a named entrypoint with logging, ops.run_log persistence, and fail-loud semantics."""
    setup_logging(level=config.logging.level, json_format=config.logging.json_format)

    launcher_params = dict(params or {})
    started_at = datetime.now(UTC)
    module = resolve_entrypoint(entrypoint_name)
    job_label = entrypoint_name.strip().split(".")[-1]

    logger.info(
        "Dispatching entrypoint=%s env=%s catalog=%s",
        entrypoint_name,
        config.env,
        config.databricks.catalog,
    )

    try:
        result = module.run(config)
    except Exception as exc:
        logger.exception("Unhandled exception while running entrypoint '%s'", entrypoint_name)
        error_msg = truncate_error_message(f"{type(exc).__name__}: {exc}") or type(exc).__name__
        failed_result = RunResult(
            job=job_label,
            env=config.env,
            status=RunStatus.FAILED,
            started_at=started_at,
            finished_at=datetime.now(UTC),
            params=launcher_params,
            error_message=error_msg,
        )
        _persist_run_log_safely(
            writer=run_log_writer,
            spark=spark,
            config=config,
            result=failed_result,
            suppress_errors=True,
        )
        raise

    merged_params = {**launcher_params, **result.params}
    final_result = result.model_copy(
        update={
            "params": merged_params,
            "finished_at": result.finished_at or datetime.now(UTC),
        }
    )

    if final_result.status is RunStatus.FAILED:
        logger.error(
            "Entrypoint '%s' returned status=failed (run_id=%s): %s",
            final_result.job,
            final_result.run_id,
            final_result.error_message,
        )
        _persist_run_log_safely(
            writer=run_log_writer,
            spark=spark,
            config=config,
            result=final_result,
            suppress_errors=True,
        )
        raise EntrypointFailedError(final_result)

    _persist_run_log_safely(
        writer=run_log_writer,
        spark=spark,
        config=config,
        result=final_result,
        suppress_errors=False,
    )
    return final_result
