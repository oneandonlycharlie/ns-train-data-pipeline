"""Unit tests for configuration loading, validation, entrypoint contract, and module boundaries."""

from __future__ import annotations

import ast
import importlib.util
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from ns_delay.config import (
    AppConfig,
    ConfigFileNotFoundError,
    ConfigValidationError,
    deep_merge,
    expand_year_month_range,
    load_config,
    validate_year_month,
)
from ns_delay.entrypoints import EntrypointModule, RunResult, RunStatus


def _minimal_base() -> dict[str, Any]:
    return {
        "project": {"name": "ns_delay", "version": "0.1.0"},
        "schemas": {
            "bronze": "bronze",
            "silver": "silver",
            "gold": "gold",
            "ops": "ops",
        },
        "pipeline": {
            "ns_services_columns": {"Stop:RDT-ID": "stop_rdt_id"},
            "ns_services_csv_options": {"header": "true", "nullValue": ""},
        },
    }


def _minimal_dev() -> dict[str, Any]:
    return {
        "env": "dev",
        "databricks": {
            "catalog": "ns_delay_dev",
            "volume_schema": "bronze",
            "volume_name": "raw_files",
        },
    }


class TestRealRepoConfig:
    """Verify the actual conf/base.yml and conf/dev.yml checked into the repo."""

    def test_load_dev_config_from_repo(self, dev_config: AppConfig) -> None:
        assert dev_config.env == "dev"
        assert dev_config.project.name == "ns_delay"
        assert dev_config.databricks.catalog == "ns_delay_dev"
        assert dev_config.databricks.volume_schema == "bronze"
        assert dev_config.databricks.volume_name == "raw_files"
        assert dev_config.databricks.volume_root == "/Volumes/ns_delay_dev/bronze/raw_files"
        assert (
            dev_config.databricks.resolve_volume_path(dev_config.databricks.volume_paths.ns_services)
            == "/Volumes/ns_delay_dev/bronze/raw_files/ns_services"
        )
        assert dev_config.schemas.bronze == "bronze"
        assert dev_config.schemas.silver == "silver"
        assert dev_config.schemas.gold == "gold"
        assert dev_config.schemas.ops == "ops"
        assert dev_config.schemas.quarantine is None
        assert dev_config.pipeline.timezone == "Europe/Amsterdam"
        assert dev_config.pipeline.delay_threshold_minutes == 3
        assert (
            dev_config.pipeline.ns_services_url_template
            == "https://opendata.rijdendetreinen.nl/public/services/services-{year_month}.csv.gz"
        )
        assert dev_config.pipeline.bronze_year_months == ()
        assert len(dev_config.pipeline.ns_services_columns) == 20
        assert dev_config.pipeline.ns_services_columns["Stop:Station code"] == "stop_station_code"
        assert dev_config.pipeline.ns_services_csv_options["nullValue"] == ""
        assert dev_config.logging.level == "DEBUG"

    def test_fqn_and_table_fqn_helpers(self, dev_config: AppConfig) -> None:
        assert dev_config.fqn("ops", "run_log") == "ns_delay_dev.ops.run_log"
        assert dev_config.table_fqn("bronze_services") == "ns_delay_dev.bronze.services"
        assert dev_config.table_fqn("silver_services") == "ns_delay_dev.silver.services"
        assert (
            dev_config.table_fqn("gold_fact_stop_event")
            == "ns_delay_dev.gold.fact_stop_event"
        )
        assert dev_config.table_fqn("ops_dq_results") == "ns_delay_dev.ops.dq_results"

    def test_unconfigured_quarantine_layer_raises_clear_error(self, dev_config: AppConfig) -> None:
        with pytest.raises(ConfigValidationError, match="schemas.quarantine"):
            dev_config.schema_for("quarantine")

    def test_unknown_table_key_raises_key_error(self, dev_config: AppConfig) -> None:
        with pytest.raises(KeyError, match="Unknown table key"):
            dev_config.table_fqn("gold_does_not_exist")

    def test_config_is_immutable(self, dev_config: AppConfig) -> None:
        with pytest.raises(ValidationError):
            dev_config.env = "prod"  # type: ignore[misc]


class TestConfigLayeringAndEnvVars:
    """Verify deep merging, runtime overrides, and environment variable discovery."""

    def test_deep_merge_does_not_mutate_inputs(self) -> None:
        base = {"a": {"x": 1, "y": 2}, "b": 10}
        override = {"a": {"y": 99, "z": 3}}
        merged = deep_merge(base, override)
        assert merged == {"a": {"x": 1, "y": 99, "z": 3}, "b": 10}
        assert base == {"a": {"x": 1, "y": 2}, "b": 10}
        assert override == {"a": {"y": 99, "z": 3}}

    def test_runtime_overrides_take_highest_precedence(self, conf_dir: Path) -> None:
        cfg = load_config(
            env="dev",
            config_dir=conf_dir,
            overrides={
                "databricks": {"catalog": "custom_cat"},
                "pipeline": {
                    "delay_threshold_minutes": 5,
                    "bronze_year_months": ["2023-01", "2026-10"],
                },
                "schemas": {"quarantine": "quarantine"},
            },
        )
        assert cfg.databricks.catalog == "custom_cat"
        assert cfg.pipeline.delay_threshold_minutes == 5
        assert cfg.pipeline.bronze_year_months == ("2023-01", "2026-10")
        assert cfg.fqn("quarantine", "services") == "custom_cat.quarantine.services"
        # Non-overridden sibling keys from dev.yml remain intact
        assert cfg.databricks.volume_name == "raw_files"

    def test_env_vars_resolve_env_and_config_dir(
        self, monkeypatch: pytest.MonkeyPatch, conf_dir: Path
    ) -> None:
        monkeypatch.setenv("NS_DELAY_ENV", "dev")
        monkeypatch.setenv("NS_DELAY_CONFIG_DIR", str(conf_dir))
        cfg = load_config()
        assert cfg.env == "dev"
        assert cfg.databricks.catalog == "ns_delay_dev"


class TestConfigValidationErrors:
    """Verify missing required fields and invalid values produce clear validation errors."""

    def test_loading_base_without_env_fails_with_required_fields(
        self, monkeypatch: pytest.MonkeyPatch, conf_dir: Path
    ) -> None:
        monkeypatch.delenv("NS_DELAY_ENV", raising=False)
        with pytest.raises(ConfigValidationError) as exc_info:
            load_config(env=None, config_dir=conf_dir)
        message = str(exc_info.value)
        assert "env" in message
        assert "databricks.catalog" in message
        assert "databricks.volume_schema" in message
        assert "databricks.volume_name" in message

    @pytest.mark.parametrize(
        ("missing_path", "mutate"),
        [
            ("project.name", lambda b, d: b["project"].pop("name")),
            ("env", lambda b, d: d.pop("env")),
            ("databricks.catalog", lambda b, d: d["databricks"].pop("catalog")),
            ("databricks.volume_schema", lambda b, d: d["databricks"].pop("volume_schema")),
            ("databricks.volume_name", lambda b, d: d["databricks"].pop("volume_name")),
            (
                "schemas.bronze",
                lambda b, d: b["schemas"].pop("bronze"),
            ),
            (
                "pipeline.ns_services_columns",
                lambda b, d: b["pipeline"].pop("ns_services_columns"),
            ),
            (
                "pipeline.ns_services_csv_options",
                lambda b, d: b["pipeline"].pop("ns_services_csv_options"),
            ),
        ],
    )
    def test_missing_required_field_raises_clear_error(
        self,
        make_config_dir: Any,
        missing_path: str,
        mutate: Any,
    ) -> None:
        base = _minimal_base()
        dev = _minimal_dev()
        mutate(base, dev)
        cfg_dir = make_config_dir(base, dev)

        with pytest.raises(ConfigValidationError, match=missing_path):
            load_config(env="dev", config_dir=cfg_dir)

    def test_unknown_extra_key_is_rejected(self, make_config_dir: Any) -> None:
        base = _minimal_base()
        dev = _minimal_dev()
        dev["unexpected_key"] = "typo"
        cfg_dir = make_config_dir(base, dev)

        with pytest.raises(ConfigValidationError, match="unexpected_key"):
            load_config(env="dev", config_dir=cfg_dir)

    def test_invalid_identifier_is_rejected(self, make_config_dir: Any) -> None:
        base = _minimal_base()
        dev = _minimal_dev()
        dev["databricks"]["catalog"] = "Invalid-Catalog!"
        cfg_dir = make_config_dir(base, dev)

        with pytest.raises(ConfigValidationError, match="databricks.catalog"):
            load_config(env="dev", config_dir=cfg_dir)

    def test_invalid_timezone_is_rejected(self, make_config_dir: Any) -> None:
        base = _minimal_base()
        base["pipeline"]["timezone"] = "Mars/Olympus_Mons"
        cfg_dir = make_config_dir(base, _minimal_dev())

        with pytest.raises(ConfigValidationError, match="pipeline.timezone"):
            load_config(env="dev", config_dir=cfg_dir)

    def test_reversed_time_window_is_rejected(self, make_config_dir: Any) -> None:
        base = _minimal_base()
        base["pipeline"]["morning_peak"] = {"start": "09:00", "end": "06:30"}
        cfg_dir = make_config_dir(base, _minimal_dev())

        with pytest.raises(ConfigValidationError, match="morning_peak"):
            load_config(env="dev", config_dir=cfg_dir)

    @pytest.mark.parametrize(
        "bad_template",
        [
            "",
            "   ",
            "https://opendata.rijdendetreinen.nl/public/services/services.csv.gz",
            "https://opendata.rijdendetreinen.nl/public/services/services-{month}.csv.gz",
        ],
    )
    def test_ns_services_url_template_requires_year_month_placeholder(
        self, make_config_dir: Any, bad_template: str
    ) -> None:
        base = _minimal_base()
        base["pipeline"]["ns_services_url_template"] = bad_template
        cfg_dir = make_config_dir(base, _minimal_dev())

        with pytest.raises(ConfigValidationError, match="ns_services_url_template"):
            load_config(env="dev", config_dir=cfg_dir)

    def test_bronze_year_months_accepts_valid_values_and_trims_whitespace(
        self, make_config_dir: Any
    ) -> None:
        base = _minimal_base()
        base["pipeline"]["bronze_year_months"] = ["2023-01", " 2026-10 ", "2026-11"]
        cfg_dir = make_config_dir(base, _minimal_dev())

        cfg = load_config(env="dev", config_dir=cfg_dir)
        assert cfg.pipeline.bronze_year_months == ("2023-01", "2026-10", "2026-11")

    @pytest.mark.parametrize(
        "bad_year_month",
        ["2026-13", "2026-00", "2026-1", "26-11", "not-a-month", ""],
    )
    def test_bronze_year_months_rejects_invalid_values(
        self, make_config_dir: Any, bad_year_month: str
    ) -> None:
        base = _minimal_base()
        base["pipeline"]["bronze_year_months"] = [bad_year_month]
        cfg_dir = make_config_dir(base, _minimal_dev())

        with pytest.raises(ConfigValidationError, match="bronze_year_months"):
            load_config(env="dev", config_dir=cfg_dir)

    def test_expand_year_month_range_across_years(self) -> None:
        assert expand_year_month_range("2023-11", "2024-02") == (
            "2023-11",
            "2023-12",
            "2024-01",
            "2024-02",
        )
        full_range = expand_year_month_range("2023-01", "2026-11")
        assert len(full_range) == 47
        assert full_range[0] == "2023-01"
        assert full_range[-1] == "2026-11"
        assert expand_year_month_range("2026-11", "2026-11") == ("2026-11",)

    def test_expand_year_month_range_rejects_invalid_bounds(self) -> None:
        assert validate_year_month(" 2026-11 ") == "2026-11"
        with pytest.raises(ValueError, match="must not be after"):
            expand_year_month_range("2024-02", "2023-11")
        with pytest.raises(ValueError, match="start_year_month"):
            expand_year_month_range("2026-13", "2026-12")
        with pytest.raises(ValueError, match="end_year_month"):
            expand_year_month_range("2026-01", "2026-1")

    def test_ns_services_columns_and_csv_options_validation(self, make_config_dir: Any) -> None:
        base = _minimal_base()
        base["pipeline"]["ns_services_columns"] = {}
        with pytest.raises(ConfigValidationError, match="ns_services_columns"):
            load_config(env="dev", config_dir=make_config_dir(base, _minimal_dev()))

        base = _minimal_base()
        base["pipeline"]["ns_services_columns"] = {"A": "dup_col", "B": "dup_col"}
        with pytest.raises(ConfigValidationError, match="duplicate target column"):
            load_config(env="dev", config_dir=make_config_dir(base, _minimal_dev()))

        base = _minimal_base()
        base["pipeline"]["ns_services_columns"] = {"A": "Bad-Name"}
        with pytest.raises(ConfigValidationError, match="snake_case"):
            load_config(env="dev", config_dir=make_config_dir(base, _minimal_dev()))

        base = _minimal_base()
        base["pipeline"]["ns_services_csv_options"] = {}
        with pytest.raises(ConfigValidationError, match="ns_services_csv_options"):
            load_config(env="dev", config_dir=make_config_dir(base, _minimal_dev()))

    def test_missing_env_file_raises_not_found(self, conf_dir: Path) -> None:
        with pytest.raises(ConfigFileNotFoundError, match="staging.yml"):
            load_config(env="staging", config_dir=conf_dir)

    def test_non_mapping_yaml_raises_validation_error(self, tmp_path: Path) -> None:
        cfg_dir = tmp_path / "bad_conf"
        cfg_dir.mkdir()
        (cfg_dir / "base.yml").write_text("- item1\n- item2\n", encoding="utf-8")

        with pytest.raises(ConfigValidationError, match="YAML mapping"):
            load_config(env=None, config_dir=cfg_dir)


class TestEntrypointContract:
    """Verify the uniform run(config: AppConfig) -> RunResult contract."""

    def test_entrypoint_protocol_and_run_result(self, dev_config: AppConfig) -> None:
        class _DummyEntrypoint:
            def run(self, config: AppConfig) -> RunResult:
                started = datetime.now(UTC)
                finished = started + timedelta(seconds=2.5)
                return RunResult(
                    job="smoke_test",
                    env=config.env,
                    status=RunStatus.SUCCESS,
                    started_at=started,
                    finished_at=finished,
                    rows_processed=42,
                    metrics={"tables_written": 1},
                )

        ep = _DummyEntrypoint()
        assert isinstance(ep, EntrypointModule)
        result = ep.run(dev_config)
        assert result.status is RunStatus.SUCCESS
        assert result.env == "dev"
        assert result.rows_processed == 42
        assert result.duration_seconds == pytest.approx(2.5)

    def test_failed_run_result_requires_error_message(self) -> None:
        with pytest.raises(ValidationError, match="error_message"):
            RunResult(job="bronze_ingest", env="dev", status=RunStatus.FAILED)

    def test_finished_before_started_is_rejected(self) -> None:
        now = datetime.now(UTC)
        with pytest.raises(ValidationError, match="finished_at"):
            RunResult(
                job="bronze_ingest",
                env="dev",
                status=RunStatus.SUCCESS,
                started_at=now,
                finished_at=now - timedelta(seconds=1),
            )


class TestModuleDependencyDirection:
    """Enforce the strict one-way import architecture defined in docs/design.md."""

    ALLOWED_INTERNAL_IMPORTS: dict[str, set[str]] = {
        "config": {"config"},
        "utils": {"utils"},
        "ingestion": {"ingestion", "config", "utils"},
        "transform": {"transform", "config", "utils"},
        "quality": {"quality", "config", "utils"},
        "entrypoints": {"entrypoints", "config", "ingestion", "transform", "quality", "utils"},
    }

    def test_package_imports_respect_dependency_direction(self, repo_root: Path) -> None:
        pkg_root = repo_root / "src" / "ns_delay"
        violations: list[str] = []

        for py_file in sorted(pkg_root.rglob("*.py")):
            rel_parts = py_file.relative_to(pkg_root).parts
            if len(rel_parts) < 2:
                continue
            layer = rel_parts[0]
            if layer not in self.ALLOWED_INTERNAL_IMPORTS:
                continue

            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            allowed = self.ALLOWED_INTERNAL_IMPORTS[layer]

            for node in ast.walk(tree):
                imported_targets: list[str] = []
                if isinstance(node, ast.Import):
                    imported_targets.extend(alias.name for alias in node.names)
                elif isinstance(node, ast.ImportFrom) and node.module:
                    imported_targets.append(node.module)

                for target in imported_targets:
                    if target.startswith("ns_delay."):
                        target_layer = target.split(".")[1]
                        if target_layer not in allowed:
                            violations.append(
                                f"{py_file.relative_to(repo_root)} (layer '{layer}') "
                                f"imports forbidden layer '{target_layer}' via '{target}'"
                            )

        assert not violations, "Module dependency violations found:\n" + "\n".join(violations)


def _load_launcher_module(repo_root: Path) -> Any:
    launcher_path = repo_root / "notebooks" / "run_config.py"
    spec = importlib.util.spec_from_file_location("ns_delay_run_config_test", launcher_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestLauncherParamsOverrides:
    """Verify notebooks/run_config.py bridges year_months or range params into AppConfig."""

    def test_empty_or_non_override_params_produce_no_overrides(
        self, repo_root: Path, conf_dir: Path
    ) -> None:
        launcher = _load_launcher_module(repo_root)
        assert launcher.extract_config_overrides({}) == {}
        assert (
            launcher.extract_config_overrides({"bundle_target": "dev", "catalog": "ns_delay_dev"})
            == {}
        )
        assert launcher.extract_config_overrides({"year_months": ""}) == {}
        assert launcher.extract_config_overrides({"year_months": None}) == {}
        assert (
            launcher.extract_config_overrides({"start_year_month": "", "end_year_month": ""})
            == {}
        )

        cfg = load_config(env="dev", config_dir=conf_dir, overrides=None)
        assert cfg.pipeline.bronze_year_months == ()

    def test_year_months_list_and_csv_string_override_config(
        self, repo_root: Path, conf_dir: Path
    ) -> None:
        launcher = _load_launcher_module(repo_root)

        list_overrides = launcher.extract_config_overrides(
            {"year_months": ["2023-01", " 2026-10 "], "bundle_target": "dev"}
        )
        assert list_overrides == {"pipeline": {"bronze_year_months": ["2023-01", "2026-10"]}}
        cfg_from_list = load_config(env="dev", config_dir=conf_dir, overrides=list_overrides)
        assert cfg_from_list.pipeline.bronze_year_months == ("2023-01", "2026-10")

        csv_overrides = launcher.extract_config_overrides(
            {"year_months": "2023-01, 2026-10 ,2026-11"}
        )
        assert csv_overrides == {
            "pipeline": {"bronze_year_months": ["2023-01", "2026-10", "2026-11"]}
        }
        cfg_from_csv = load_config(env="dev", config_dir=conf_dir, overrides=csv_overrides)
        assert cfg_from_csv.pipeline.bronze_year_months == ("2023-01", "2026-10", "2026-11")

    def test_start_and_end_year_month_range_overrides_config(
        self, repo_root: Path, conf_dir: Path
    ) -> None:
        launcher = _load_launcher_module(repo_root)

        overrides = launcher.extract_config_overrides(
            {"start_year_month": "2023-11", "end_year_month": "2024-02"}
        )
        assert overrides == {
            "pipeline": {"bronze_year_months": ["2023-11", "2023-12", "2024-01", "2024-02"]}
        }
        cfg = load_config(env="dev", config_dir=conf_dir, overrides=overrides)
        assert cfg.pipeline.bronze_year_months == ("2023-11", "2023-12", "2024-01", "2024-02")

        full_overrides = launcher.extract_config_overrides(
            {"start_year_month": "2023-01", "end_year_month": "2026-11"}
        )
        assert len(full_overrides["pipeline"]["bronze_year_months"]) == 47

    def test_invalid_or_conflicting_year_month_params_raise_value_error(
        self, repo_root: Path
    ) -> None:
        launcher = _load_launcher_module(repo_root)
        with pytest.raises(ValueError, match="year_months"):
            launcher.extract_config_overrides({"year_months": 202611})
        with pytest.raises(ValueError, match="year_months"):
            launcher.extract_config_overrides({"year_months": ["2026-11", 123]})
        with pytest.raises(ValueError, match="cannot combine"):
            launcher.extract_config_overrides(
                {
                    "year_months": ["2023-01"],
                    "start_year_month": "2023-01",
                    "end_year_month": "2023-02",
                }
            )
        with pytest.raises(ValueError, match="both 'start_year_month' and 'end_year_month'"):
            launcher.extract_config_overrides({"start_year_month": "2023-01"})
        with pytest.raises(ValueError, match="both 'start_year_month' and 'end_year_month'"):
            launcher.extract_config_overrides({"end_year_month": "2023-02"})
        with pytest.raises(ValueError, match="must not be after"):
            launcher.extract_config_overrides(
                {"start_year_month": "2024-02", "end_year_month": "2023-11"}
            )
