"""Persistence helpers for the Tier 2 run audit table (`ops.run_log`).

Implements ADR-0002: one summary row per task execution, error message
truncation, and Delta auto-compaction table properties.
"""

from __future__ import annotations

import json
from typing import Any

from ns_delay.config import AppConfig
from ns_delay.entrypoints.base import RunResult
from ns_delay.utils.logging import get_logger

logger = get_logger(__name__)

MAX_ERROR_MESSAGE_LENGTH = 2000


def truncate_error_message(
    message: str | None,
    max_length: int = MAX_ERROR_MESSAGE_LENGTH,
) -> str | None:
    """Truncate long failure messages so ops.run_log stays compact."""
    if message is None:
        return None
    if max_length < 4:
        raise ValueError("max_length must be at least 4")
    if len(message) <= max_length:
        return message
    return message[: max_length - 3] + "..."


def build_run_log_record(result: RunResult) -> dict[str, Any]:
    """Convert a RunResult into a flat dictionary matching the ops.run_log schema."""
    return {
        "run_id": result.run_id,
        "job": result.job,
        "env": str(result.env),
        "params": json.dumps(result.params, sort_keys=True, default=str),
        "status": str(result.status),
        "started_at": result.started_at,
        "finished_at": result.finished_at,
        "rows_processed": int(result.rows_processed),
        "metrics": json.dumps(result.metrics, sort_keys=True, default=str),
        "error_message": truncate_error_message(result.error_message),
    }


def run_log_ddl(config: AppConfig) -> list[str]:
    """Return idempotent SQL DDL statements for the ops.run_log Delta table."""
    catalog = config.databricks.catalog
    ops_schema = config.schema_for("ops")
    table_fqn = config.table_fqn("ops_run_log")
    return [
        f"CREATE CATALOG IF NOT EXISTS {catalog}",
        f"CREATE SCHEMA IF NOT EXISTS {catalog}.{ops_schema}",
        (
            f"CREATE TABLE IF NOT EXISTS {table_fqn} (\n"
            "  run_id STRING NOT NULL,\n"
            "  job STRING NOT NULL,\n"
            "  env STRING NOT NULL,\n"
            "  params STRING,\n"
            "  status STRING NOT NULL,\n"
            "  started_at TIMESTAMP NOT NULL,\n"
            "  finished_at TIMESTAMP,\n"
            "  rows_processed BIGINT,\n"
            "  metrics STRING,\n"
            "  error_message STRING\n"
            ") USING DELTA\n"
            "TBLPROPERTIES ('delta.autoOptimize.autoCompact' = 'true')"
        ),
    ]


def _get_run_log_spark_schema() -> Any:
    """Lazily construct the PySpark StructType for ops.run_log when PySpark is installed."""
    try:
        from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType
    except ImportError:
        return None

    return StructType(
        [
            StructField("run_id", StringType(), nullable=False),
            StructField("job", StringType(), nullable=False),
            StructField("env", StringType(), nullable=False),
            StructField("params", StringType(), nullable=True),
            StructField("status", StringType(), nullable=False),
            StructField("started_at", TimestampType(), nullable=False),
            StructField("finished_at", TimestampType(), nullable=True),
            StructField("rows_processed", LongType(), nullable=True),
            StructField("metrics", StringType(), nullable=True),
            StructField("error_message", StringType(), nullable=True),
        ]
    )


def ensure_run_log_table(spark: Any, config: AppConfig) -> str:
    """Ensure the Unity Catalog catalog, ops schema, and ops.run_log Delta table exist."""
    statements = run_log_ddl(config)
    table_fqn = config.table_fqn("ops_run_log")

    for index, stmt in enumerate(statements):
        try:
            spark.sql(stmt)
        except Exception:
            if index == 0:
                # Some workspaces restrict CREATE CATALOG even when the catalog already exists.
                logger.warning(
                    "Skipping CREATE CATALOG statement; assuming catalog '%s' already exists.",
                    config.databricks.catalog,
                )
            else:
                raise

    return table_fqn


def write_run_log(spark: Any, config: AppConfig, result: RunResult) -> dict[str, Any]:
    """Append a single RunResult summary row to ops.run_log and return the written record."""
    table_fqn = ensure_run_log_table(spark, config)
    record = build_run_log_record(result)
    schema = _get_run_log_spark_schema()

    if schema is not None:
        df = spark.createDataFrame([record], schema=schema)
    else:
        df = spark.createDataFrame([record])

    df.write.mode("append").saveAsTable(table_fqn)
    logger.info(
        "Persisted run_log row run_id=%s job=%s env=%s status=%s -> %s",
        result.run_id,
        result.job,
        result.env,
        result.status,
        table_fqn,
    )
    return record
