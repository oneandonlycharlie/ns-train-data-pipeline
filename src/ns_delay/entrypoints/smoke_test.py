"""Block #3 smoke-test entrypoint.

Validates the end-to-end Package-First execution path on Databricks Free Edition:
- Loads validated AppConfig
- Bootstraps Unity Catalog namespace (catalog, bronze/silver/gold/ops schemas, landing volume)
- Verifies Spark compute connectivity
- Returns a RunResult that the runner persists to ops.run_log
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from ns_delay.config import AppConfig
from ns_delay.entrypoints.base import RunResult, RunStatus
from ns_delay.utils.logging import get_logger

logger = get_logger(__name__)

JOB_NAME = "smoke_test"


def get_active_spark_session() -> Any | None:
    """Return the active SparkSession if PySpark is available and initialized."""
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        return None
    return SparkSession.getActiveSession()


def namespace_bootstrap_ddl(config: AppConfig) -> list[str]:
    """Return idempotent Unity Catalog DDL statements for the target environment."""
    catalog = config.databricks.catalog
    schemas = [
        config.schemas.bronze,
        config.schemas.silver,
        config.schemas.gold,
        config.schemas.ops,
    ]
    if config.schemas.quarantine is not None:
        schemas.append(config.schemas.quarantine)

    statements = [f"CREATE CATALOG IF NOT EXISTS {catalog}"]
    for schema_name in dict.fromkeys(schemas):
        statements.append(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_name}")

    statements.append(
        f"CREATE VOLUME IF NOT EXISTS "
        f"{catalog}.{config.databricks.volume_schema}.{config.databricks.volume_name}"
    )
    return statements


def _bootstrap_namespace(spark: Any, config: AppConfig) -> int:
    """Execute idempotent catalog/schema/volume DDL on an active SparkSession."""
    executed = 0
    for index, stmt in enumerate(namespace_bootstrap_ddl(config)):
        try:
            spark.sql(stmt)
            executed += 1
        except Exception:
            if index == 0:
                logger.warning(
                    "Skipping CREATE CATALOG statement; assuming catalog '%s' already exists.",
                    config.databricks.catalog,
                )
            else:
                raise
    return executed


def run(config: AppConfig) -> RunResult:
    """Execute the Block #3 smoke test and return a structured RunResult."""
    started_at = datetime.now(UTC)
    run_log_table = config.table_fqn("ops_run_log")

    logger.info(
        "Starting %s entrypoint (env=%s, catalog=%s, volume_root=%s, run_log=%s)",
        JOB_NAME,
        config.env,
        config.databricks.catalog,
        config.databricks.volume_root,
        run_log_table,
    )

    spark = get_active_spark_session()
    ddl_executed = 0
    spark_connected = 0

    if spark is not None:
        ddl_executed = _bootstrap_namespace(spark, config)
        rows = spark.sql("SELECT 1 AS health_check").collect()
        spark_connected = 1 if rows and rows[0][0] == 1 else 0
        logger.info(
            "Spark connectivity verified (ddl_executed=%d, volume_root=%s)",
            ddl_executed,
            config.databricks.volume_root,
        )
    else:
        logger.info("No active SparkSession detected; running local smoke check only.")

    finished_at = datetime.now(UTC)
    result = RunResult(
        job=JOB_NAME,
        env=config.env,
        status=RunStatus.SUCCESS,
        started_at=started_at,
        finished_at=finished_at,
        rows_processed=1,
        metrics={
            "catalog": config.databricks.catalog,
            "volume_root": config.databricks.volume_root,
            "spark_connected": spark_connected,
            "ddl_statements_executed": ddl_executed,
        },
    )
    logger.info(
        "Completed %s entrypoint (run_id=%s, status=%s, duration=%.3fs)",
        JOB_NAME,
        result.run_id,
        result.status,
        result.duration_seconds or 0.0,
    )
    return result
