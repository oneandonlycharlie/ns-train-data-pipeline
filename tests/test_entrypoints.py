"""Unit tests for Block #3 entrypoints, ops.run_log helpers, runner, and thin launcher."""

from __future__ import annotations

import ast
import json
import types
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from ns_delay.config import AppConfig
from ns_delay.entrypoints import (
    MAX_ERROR_MESSAGE_LENGTH,
    EntrypointError,
    EntrypointFailedError,
    EntrypointModule,
    RunResult,
    RunStatus,
    build_run_log_record,
    ensure_run_log_table,
    execute_entrypoint,
    parse_params_json,
    resolve_bundle_root,
    resolve_entrypoint,
    resolve_entrypoint_module_name,
    run_log_ddl,
    smoke_test,
    truncate_error_message,
    write_run_log,
)


class _FakeDataFrameWriter:
    def __init__(self, spark: _FakeSparkSession, rows: list[dict[str, Any]]) -> None:
        self._spark = spark
        self._rows = rows
        self._mode: str | None = None

    def mode(self, save_mode: str) -> _FakeDataFrameWriter:
        self._mode = save_mode
        return self

    def saveAsTable(self, table_fqn: str) -> None:
        self._spark.writes.append((table_fqn, self._mode, self._rows))


class _FakeDataFrame:
    def __init__(self, spark: _FakeSparkSession, rows: list[dict[str, Any]]) -> None:
        self._spark = spark
        self._rows = rows

    @property
    def write(self) -> _FakeDataFrameWriter:
        return _FakeDataFrameWriter(self._spark, self._rows)


class _FakeQueryResult:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def collect(self) -> list[tuple[Any, ...]]:
        return self._rows


class _FakeSparkSession:
    """Minimal in-memory SparkSession double for unit tests without PySpark."""

    def __init__(self, *, fail_create_catalog: bool = False) -> None:
        self.sql_statements: list[str] = []
        self.writes: list[tuple[str, str | None, list[dict[str, Any]]]] = []
        self.fail_create_catalog = fail_create_catalog

    def sql(self, query: str) -> _FakeQueryResult:
        self.sql_statements.append(query)
        if self.fail_create_catalog and query.startswith("CREATE CATALOG"):
            raise PermissionError("CREATE CATALOG denied")
        if query.startswith("SELECT 1"):
            return _FakeQueryResult([(1,)])
        return _FakeQueryResult([])

    def createDataFrame(
        self, rows: list[dict[str, Any]], schema: Any = None
    ) -> _FakeDataFrame:
        return _FakeDataFrame(self, rows)


class TestRunLogHelpers:
    """Verify ops.run_log DDL, truncation, record serialization, and Spark writes."""

    def test_truncate_error_message(self) -> None:
        assert truncate_error_message(None) is None
        assert truncate_error_message("short error") == "short error"

        long_msg = "x" * (MAX_ERROR_MESSAGE_LENGTH + 250)
        truncated = truncate_error_message(long_msg)
        assert truncated is not None
        assert len(truncated) == MAX_ERROR_MESSAGE_LENGTH
        assert truncated.endswith("...")

    def test_build_run_log_record_serializes_fields(self) -> None:
        started = datetime.now(UTC)
        finished = started + timedelta(seconds=1)
        result = RunResult(
            run_id="abc123",
            job="smoke_test",
            env="dev",
            status=RunStatus.SUCCESS,
            started_at=started,
            finished_at=finished,
            params={"b": 2, "a": 1},
            rows_processed=10,
            metrics={"catalog": "ns_delay_dev"},
        )
        record = build_run_log_record(result)
        assert record["run_id"] == "abc123"
        assert record["job"] == "smoke_test"
        assert record["env"] == "dev"
        assert record["status"] == "success"
        assert record["rows_processed"] == 10
        assert json.loads(record["params"]) == {"a": 1, "b": 2}
        assert json.loads(record["metrics"]) == {"catalog": "ns_delay_dev"}
        assert record["error_message"] is None

    def test_run_log_ddl_targets_dev_catalog_and_autocompact(self, dev_config: AppConfig) -> None:
        stmts = run_log_ddl(dev_config)
        assert stmts[0] == "CREATE CATALOG IF NOT EXISTS ns_delay_dev"
        assert stmts[1] == "CREATE SCHEMA IF NOT EXISTS ns_delay_dev.ops"
        assert "CREATE TABLE IF NOT EXISTS ns_delay_dev.ops.run_log" in stmts[2]
        assert "delta.autoOptimize.autoCompact" in stmts[2]

    def test_write_run_log_appends_row_and_handles_catalog_permission_fallback(
        self, dev_config: AppConfig
    ) -> None:
        fake_spark = _FakeSparkSession(fail_create_catalog=True)
        result = RunResult(
            job="smoke_test",
            env=dev_config.env,
            status=RunStatus.SUCCESS,
            rows_processed=1,
        )
        table_fqn = ensure_run_log_table(fake_spark, dev_config)
        assert table_fqn == "ns_delay_dev.ops.run_log"

        record = write_run_log(fake_spark, dev_config, result)
        assert record["job"] == "smoke_test"
        assert len(fake_spark.writes) == 1
        written_table, mode, rows = fake_spark.writes[0]
        assert written_table == "ns_delay_dev.ops.run_log"
        assert mode == "append"
        assert len(rows) == 1
        assert rows[0]["run_id"] == result.run_id


class TestSmokeTestEntrypoint:
    """Verify smoke_test conforms to EntrypointModule and bootstraps UC namespace."""

    def test_smoke_test_conforms_to_protocol(self) -> None:
        assert isinstance(smoke_test, EntrypointModule)

    def test_namespace_bootstrap_ddl(self, dev_config: AppConfig) -> None:
        stmts = smoke_test.namespace_bootstrap_ddl(dev_config)
        assert stmts == [
            "CREATE CATALOG IF NOT EXISTS ns_delay_dev",
            "CREATE SCHEMA IF NOT EXISTS ns_delay_dev.bronze",
            "CREATE SCHEMA IF NOT EXISTS ns_delay_dev.silver",
            "CREATE SCHEMA IF NOT EXISTS ns_delay_dev.gold",
            "CREATE SCHEMA IF NOT EXISTS ns_delay_dev.ops",
            "CREATE VOLUME IF NOT EXISTS ns_delay_dev.bronze.raw_files",
        ]

    def test_smoke_test_runs_without_spark(
        self, monkeypatch: pytest.MonkeyPatch, dev_config: AppConfig
    ) -> None:
        monkeypatch.setattr(smoke_test, "get_active_spark_session", lambda: None)
        result = smoke_test.run(dev_config)
        assert result.status is RunStatus.SUCCESS
        assert result.job == "smoke_test"
        assert result.env == "dev"
        assert result.rows_processed == 1
        assert result.metrics["spark_connected"] == 0
        assert result.finished_at is not None

    def test_smoke_test_runs_with_spark(
        self, monkeypatch: pytest.MonkeyPatch, dev_config: AppConfig
    ) -> None:
        fake_spark = _FakeSparkSession()
        monkeypatch.setattr(smoke_test, "get_active_spark_session", lambda: fake_spark)

        result = smoke_test.run(dev_config)
        assert result.status is RunStatus.SUCCESS
        assert result.metrics["spark_connected"] == 1
        assert result.metrics["ddl_statements_executed"] == 6
        assert any(
            stmt.startswith("CREATE VOLUME IF NOT EXISTS") for stmt in fake_spark.sql_statements
        )
        assert "SELECT 1 AS health_check" in fake_spark.sql_statements


class TestRunnerAndFailLoudSemantics:
    """Verify entrypoint resolution, param parsing, and ADR-0002 fail-loud execution."""

    def test_resolve_entrypoint_accepts_short_and_full_names(self) -> None:
        assert resolve_entrypoint_module_name("smoke_test") == "ns_delay.entrypoints.smoke_test"
        assert (
            resolve_entrypoint_module_name("ns_delay.entrypoints.smoke_test")
            == "ns_delay.entrypoints.smoke_test"
        )
        mod = resolve_entrypoint("smoke_test")
        assert mod is smoke_test

    @pytest.mark.parametrize(
        "bad_name",
        [
            "",
            "os",
            "ns_delay.config.config",
            "base",
            "runner",
            "run_log",
            "../evil",
            "does_not_exist",
        ],
    )
    def test_resolve_entrypoint_rejects_disallowed_or_missing_names(self, bad_name: str) -> None:
        with pytest.raises(EntrypointError):
            resolve_entrypoint(bad_name)

    def test_parse_params_json(self) -> None:
        assert parse_params_json(None) == {}
        assert parse_params_json("") == {}
        assert parse_params_json('{"month": "2026-11"}') == {"month": "2026-11"}

        with pytest.raises(ValueError, match="Invalid params_json"):
            parse_params_json("{not valid json")
        with pytest.raises(ValueError, match="JSON object"):
            parse_params_json('["not", "a", "dict"]')

    def test_resolve_bundle_root(self, repo_root: Path) -> None:
        assert resolve_bundle_root(str(repo_root)) == repo_root.resolve()
        assert resolve_bundle_root(start_dir=repo_root / "notebooks") == repo_root.resolve()

        with pytest.raises(FileNotFoundError):
            resolve_bundle_root("/nonexistent/path/for/ns_delay")

    def test_execute_entrypoint_success_persists_run_log(
        self, monkeypatch: pytest.MonkeyPatch, dev_config: AppConfig
    ) -> None:
        monkeypatch.setattr(smoke_test, "get_active_spark_session", lambda: None)
        fake_spark = _FakeSparkSession()

        result = execute_entrypoint(
            "smoke_test",
            dev_config,
            params={"bundle_target": "dev"},
            spark=fake_spark,
        )
        assert result.status is RunStatus.SUCCESS
        assert result.params == {"bundle_target": "dev"}
        assert len(fake_spark.writes) == 1
        assert fake_spark.writes[0][0] == "ns_delay_dev.ops.run_log"

    def test_execute_entrypoint_re_raises_unhandled_exception_and_logs_failure(
        self, monkeypatch: pytest.MonkeyPatch, dev_config: AppConfig
    ) -> None:
        recorded: list[RunResult] = []
        exploding_mod = types.SimpleNamespace(
            run=lambda cfg: (_ for _ in ()).throw(ValueError("bad input"))
        )
        monkeypatch.setattr(
            "ns_delay.entrypoints.runner.resolve_entrypoint", lambda name: exploding_mod
        )

        with pytest.raises(ValueError, match="bad input"):
            execute_entrypoint(
                "exploding",
                dev_config,
                params={"attempt": 1},
                run_log_writer=lambda _spark, _cfg, res: recorded.append(res),
            )

        assert len(recorded) == 1
        assert recorded[0].status is RunStatus.FAILED
        assert recorded[0].error_message == "ValueError: bad input"
        assert recorded[0].params == {"attempt": 1}

    def test_execute_entrypoint_preserves_original_exception_when_run_log_write_fails(
        self, monkeypatch: pytest.MonkeyPatch, dev_config: AppConfig
    ) -> None:
        exploding_mod = types.SimpleNamespace(
            run=lambda cfg: (_ for _ in ()).throw(RuntimeError("primary failure"))
        )
        monkeypatch.setattr(
            "ns_delay.entrypoints.runner.resolve_entrypoint", lambda name: exploding_mod
        )

        def _broken_writer(_spark: Any, _cfg: AppConfig, _res: RunResult) -> None:
            raise OSError("audit table unreachable")

        with pytest.raises(RuntimeError, match="primary failure"):
            execute_entrypoint("exploding", dev_config, run_log_writer=_broken_writer)

    def test_execute_entrypoint_raises_on_explicit_failed_status(
        self, monkeypatch: pytest.MonkeyPatch, dev_config: AppConfig
    ) -> None:
        recorded: list[RunResult] = []
        failing_mod = types.SimpleNamespace(
            run=lambda cfg: RunResult(
                job="dq_gate",
                env=cfg.env,
                status=RunStatus.FAILED,
                error_message="DQ check failed: null station_code",
            )
        )
        monkeypatch.setattr(
            "ns_delay.entrypoints.runner.resolve_entrypoint", lambda name: failing_mod
        )

        with pytest.raises(EntrypointFailedError, match="DQ check failed") as exc_info:
            execute_entrypoint(
                "dq_gate",
                dev_config,
                run_log_writer=lambda _spark, _cfg, res: recorded.append(res),
            )

        assert exc_info.value.result.status is RunStatus.FAILED
        assert len(recorded) == 1
        assert recorded[0].status is RunStatus.FAILED


class TestThinLauncherNotebook:
    """Verify notebooks/run_config.py is valid Python and contains zero business logic."""

    def test_launcher_notebook_syntax_and_header(self, repo_root: Path) -> None:
        launcher = repo_root / "notebooks" / "run_config.py"
        source = launcher.read_text(encoding="utf-8")
        assert source.startswith("# Databricks notebook source")
        tree = ast.parse(source, filename=str(launcher))

        # Thin launcher must not import ingestion, transform, or quality directly.
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith(
                    ("ns_delay.ingestion", "ns_delay.transform", "ns_delay.quality")
                )
