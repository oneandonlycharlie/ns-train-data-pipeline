"""Unit tests for configuration loading, validation, entrypoint contract, and module boundaries."""

from __future__ import annotations

import ast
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
    load_config,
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
    }


def _minimal_dev() -> dict[str, Any]:
    return {
        "env": "dev",
        "databricks": {
            "catalog": "workspace",
            "volume_schema": "dev_bronze",
            "volume_name": "raw_files",
        },
        "schemas": {
            "bronze": "dev_bronze",
            "silver": "dev_silver",
            "gold": "dev_gold",
            "ops": "dev_ops",
        },
    }


class TestRealRepoConfig:
    """Verify the actual conf/base.yml and conf/dev.yml checked into the repo."""

    def test_load_dev_config_from_repo(self, dev_config: AppConfig) -> None:
        assert dev_config.env == "dev"
        assert dev_config.project.name == "ns_delay"
        assert dev_config.databricks.catalog == "workspace"
        assert dev_config.databricks.volume_root == "/Volumes/workspace/dev_bronze/raw_files"
        assert (
            dev_config.databricks.resolve_volume_path(dev_config.databricks.volume_paths.ns_services)
            == "/Volumes/workspace/dev_bronze/raw_files/ns_services"
        )
        assert dev_config.schemas.bronze == "dev_bronze"
        assert dev_config.schemas.silver == "dev_silver"
        assert dev_config.schemas.gold == "dev_gold"
        assert dev_config.schemas.ops == "dev_ops"
        assert dev_config.schemas.quarantine is None
        assert dev_config.pipeline.timezone == "Europe/Amsterdam"
        assert dev_config.pipeline.delay_threshold_minutes == 3
        assert dev_config.logging.level == "DEBUG"

    def test_fqn_and_table_fqn_helpers(self, dev_config: AppConfig) -> None:
        assert dev_config.fqn("ops", "run_log") == "workspace.dev_ops.run_log"
        assert dev_config.table_fqn("bronze_services") == "workspace.dev_bronze.services"
        assert dev_config.table_fqn("silver_services") == "workspace.dev_silver.services"
        assert (
            dev_config.table_fqn("gold_fact_stop_event")
            == "workspace.dev_gold.fact_stop_event"
        )
        assert dev_config.table_fqn("ops_dq_results") == "workspace.dev_ops.dq_results"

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
                "pipeline": {"delay_threshold_minutes": 5},
                "schemas": {"quarantine": "dev_quarantine"},
            },
        )
        assert cfg.databricks.catalog == "custom_cat"
        assert cfg.pipeline.delay_threshold_minutes == 5
        assert cfg.fqn("quarantine", "services") == "custom_cat.dev_quarantine.services"
        # Non-overridden sibling keys from dev.yml remain intact
        assert cfg.databricks.volume_name == "raw_files"

    def test_env_vars_resolve_env_and_config_dir(
        self, monkeypatch: pytest.MonkeyPatch, conf_dir: Path
    ) -> None:
        monkeypatch.setenv("NS_DELAY_ENV", "dev")
        monkeypatch.setenv("NS_DELAY_CONFIG_DIR", str(conf_dir))
        cfg = load_config()
        assert cfg.env == "dev"
        assert cfg.databricks.catalog == "workspace"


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
                lambda b, d: (b["schemas"].pop("bronze"), d["schemas"].pop("bronze")),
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
        base["pipeline"] = {"timezone": "Mars/Olympus_Mons"}
        cfg_dir = make_config_dir(base, _minimal_dev())

        with pytest.raises(ConfigValidationError, match="pipeline.timezone"):
            load_config(env="dev", config_dir=cfg_dir)

    def test_reversed_time_window_is_rejected(self, make_config_dir: Any) -> None:
        base = _minimal_base()
        base["pipeline"] = {"morning_peak": {"start": "09:00", "end": "06:30"}}
        cfg_dir = make_config_dir(base, _minimal_dev())

        with pytest.raises(ConfigValidationError, match="morning_peak"):
            load_config(env="dev", config_dir=cfg_dir)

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
