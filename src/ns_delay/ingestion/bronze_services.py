"""Bronze ingestion and fault-tolerant backfill for NS monthly train services (Block #6)."""

from __future__ import annotations

import csv
import gzip
import os
import time
import urllib.error
import urllib.request
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ns_delay.config import AppConfig, validate_year_month
from ns_delay.utils.logging import get_logger

logger = get_logger(__name__)

_DOWNLOAD_TIMEOUT = 120
_CHUNK_SIZE = 1024 * 1024
_USER_AGENT = "ns-delay-pipeline/0.1"


class SchemaDriftError(ValueError):
    """Raised when required NS services CSV columns are missing, renamed, or duplicated."""


@dataclass(frozen=True)
class MonthIngestResult:
    """Plain per-month outcome returned by Bronze ingestion and backfill."""

    year_month: str
    status: str  # "SUCCESS" or "FAILED"
    rows_processed: int
    source_file: str
    error_message: str | None = None
    duration_seconds: float = 0.0


def services_file_name(year_month: str) -> str:
    return f"services-{validate_year_month(year_month)}.csv.gz"


def volume_file_path(config: AppConfig, year_month: str) -> Path:
    subpath = f"{config.databricks.volume_paths.ns_services}/{services_file_name(year_month)}"
    return Path(config.databricks.resolve_volume_path(subpath))


def _remote_content_length(
    url: str, *, timeout_seconds: int, http_open: Callable[..., Any]
) -> int | None:
    req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": _USER_AGENT})
    try:
        with http_open(req, timeout=timeout_seconds) as resp:
            raw_len = resp.headers.get("Content-Length")
            return int(raw_len) if raw_len and raw_len.isdigit() else None
    except (urllib.error.URLError, OSError, ValueError):
        return None


def download_month_to_volume(
    config: AppConfig,
    year_month: str,
    *,
    force_redownload: bool = False,
    timeout_seconds: int = _DOWNLOAD_TIMEOUT,
    chunk_size: int = _CHUNK_SIZE,
    opener: Callable[..., Any] | None = None,
) -> Path:
    """Stream services-{year_month}.csv.gz directly into the UC Volume (no /tmp staging)."""
    ym = validate_year_month(year_month)
    target_path = volume_file_path(config, ym)
    url = config.pipeline.ns_services_url_template.format(year_month=ym)
    http_open = opener or urllib.request.urlopen

    remote_size = _remote_content_length(url, timeout_seconds=timeout_seconds, http_open=http_open)
    if (
        not force_redownload
        and target_path.is_file()
        and remote_size is not None
        and target_path.stat().st_size == remote_size
    ):
        logger.info("Skipping %s; %s matches remote size (%d B)", ym, target_path, remote_size)
        return target_path

    target_path.parent.mkdir(parents=True, exist_ok=True)
    part_path = target_path.with_name(f"{target_path.name}.part")
    req = urllib.request.Request(url, headers={"User-Agent": _USER_AGENT})

    logger.info("Streaming %s -> %s", url, target_path)
    bytes_written = 0
    try:
        with http_open(req, timeout=timeout_seconds) as resp, part_path.open("wb") as out:
            while chunk := resp.read(chunk_size):
                out.write(chunk)
                bytes_written += len(chunk)
        os.replace(part_path, target_path)
    except Exception:
        part_path.unlink(missing_ok=True)
        raise

    logger.info("Downloaded %s (%d B) -> %s", ym, bytes_written, target_path)
    return target_path


def validate_csv_gz_header(
    file_path: Path | str,
    expected_columns: Mapping[str, str] | Sequence[str],
) -> list[str]:
    """Validate .csv.gz header: fail on missing/renamed/duplicate columns, warn on extras."""
    path = Path(file_path)
    with gzip.open(path, mode="rt", encoding="utf-8-sig", newline="") as fh:
        actual_header = next(csv.reader(fh), None)

    if not actual_header:
        raise SchemaDriftError(f"Empty CSV header in '{path}'")

    duplicates = sorted(col for col, count in Counter(actual_header).items() if count > 1)
    if duplicates:
        raise SchemaDriftError(f"Duplicate CSV header columns in '{path}': {duplicates}")

    expected = list(expected_columns)
    actual_set, expected_set = set(actual_header), set(expected)
    missing = [col for col in expected if col not in actual_set]
    extra = [col for col in actual_header if col not in expected_set]

    if missing:
        detail = f"missing={missing}" + (f", unexpected={extra}" if extra else "")
        raise SchemaDriftError(f"Schema drift in '{path}': {detail}")

    if extra:
        logger.warning("Extra columns in '%s'; ignoring %d column(s): %s", path, len(extra), extra)

    return actual_header


def bronze_services_ddl(config: AppConfig) -> str:
    """Return idempotent CREATE TABLE DDL for bronze.services partitioned by ingest_month."""
    table_fqn = config.table_fqn("bronze_services")
    col_defs = [f"  {col} STRING" for col in config.pipeline.ns_services_columns.values()]
    col_defs.extend(["  source_file STRING", "  ingest_month STRING", "  ingested_at TIMESTAMP"])
    columns_sql = ",\n".join(col_defs)
    return (
        f"CREATE TABLE IF NOT EXISTS {table_fqn} (\n"
        f"{columns_sql}\n"
        ") USING DELTA\n"
        "PARTITIONED BY (ingest_month)\n"
        "TBLPROPERTIES ('delta.autoOptimize.autoCompact' = 'true')"
    )


def _write_month_to_delta(
    spark: Any,
    config: AppConfig,
    file_path: Path,
    year_month: str,
    actual_header: Sequence[str],
) -> int:
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    table_fqn = config.table_fqn("bronze_services")
    raw_schema = StructType(
        [StructField(col_name, StringType(), nullable=True) for col_name in actual_header]
    )
    raw_df = (
        spark.read.schema(raw_schema)
        .options(**config.pipeline.ns_services_csv_options)
        .csv(str(file_path))
    )
    bronze_df = raw_df.select(
        *(
            F.col(f"`{raw_col}`").alias(bronze_col)
            for raw_col, bronze_col in config.pipeline.ns_services_columns.items()
        ),
        F.lit(file_path.name).alias("source_file"),
        F.lit(year_month).alias("ingest_month"),
        F.current_timestamp().alias("ingested_at"),
    )

    spark.sql(bronze_services_ddl(config))
    (
        bronze_df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"ingest_month = '{year_month}'")
        .saveAsTable(table_fqn)
    )

    rows = spark.sql(
        f"SELECT COUNT(*) FROM {table_fqn} WHERE ingest_month = '{year_month}'"
    ).collect()
    return int(rows[0][0]) if rows else 0


def ingest_month(
    spark: Any,
    config: AppConfig,
    year_month: str,
    *,
    skip_download: bool = False,
    force_redownload: bool = False,
) -> MonthIngestResult:
    """Download (unless skipped), validate header, and idempotently load one YYYY-MM to Bronze."""
    started = time.monotonic()
    ym = validate_year_month(year_month)
    file_path = (
        volume_file_path(config, ym)
        if skip_download
        else download_month_to_volume(config, ym, force_redownload=force_redownload)
    )
    actual_header = validate_csv_gz_header(file_path, config.pipeline.ns_services_columns)
    rows_processed = _write_month_to_delta(spark, config, file_path, ym, actual_header)
    duration = round(time.monotonic() - started, 3)

    logger.info("Loaded bronze.services %s: rows=%d duration=%.3fs", ym, rows_processed, duration)
    return MonthIngestResult(
        year_month=ym,
        status="SUCCESS",
        rows_processed=rows_processed,
        source_file=file_path.name,
        duration_seconds=duration,
    )


def backfill(
    spark: Any,
    config: AppConfig,
    year_months: Sequence[str],
    *,
    on_month_complete: Callable[[MonthIngestResult], Any] | None = None,
    skip_download: bool = False,
    force_redownload: bool = False,
) -> list[MonthIngestResult]:
    """Ingest YYYY-MM values sequentially, logging per-month failures without stopping."""
    results: list[MonthIngestResult] = []
    for raw_ym in year_months:
        started = time.monotonic()
        try:
            result = ingest_month(
                spark,
                config,
                raw_ym,
                skip_download=skip_download,
                force_redownload=force_redownload,
            )
        except Exception as exc:
            error_msg = f"{type(exc).__name__}: {exc}"
            logger.exception("Bronze ingestion failed for '%s': %s", raw_ym, error_msg)
            ym_label = raw_ym.strip()
            result = MonthIngestResult(
                year_month=ym_label,
                status="FAILED",
                rows_processed=0,
                source_file=f"services-{ym_label}.csv.gz",
                error_message=error_msg,
                duration_seconds=round(time.monotonic() - started, 3),
            )

        results.append(result)
        if on_month_complete is not None:
            on_month_complete(result)

    return results
