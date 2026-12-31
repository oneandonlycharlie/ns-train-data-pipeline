"""Configuration schema, YAML loading, and validation for ns_delay.

Dependency rule: this module may import ONLY Python standard library modules,
pydantic, and pyyaml. Never import from ingestion, transform, quality, utils,
or entrypoints.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

_IDENTIFIER_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_TIME_HHMM_RE = re.compile(r"^(?:[01]\d|2[0-3]):[0-5]\d$")
_YEAR_MONTH_RE = re.compile(r"^\d{4}-(?:0[1-9]|1[0-2])$")

LayerName = Literal["bronze", "silver", "gold", "ops", "quarantine"]
EnvironmentName = Literal["dev", "prod", "test"]
WeatherSourceName = Literal["knmi", "open_meteo"]
LogLevelName = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]

_LAYER_PREFIXES: tuple[LayerName, ...] = ("bronze", "silver", "gold", "ops", "quarantine")


class ConfigError(ValueError):
    """Base exception for configuration loading and validation errors."""


class ConfigFileNotFoundError(ConfigError):
    """Raised when an expected YAML configuration file cannot be found."""


class ConfigValidationError(ConfigError):
    """Raised when merged configuration fails schema or domain validation."""


def _validate_identifier(value: str, field_label: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_label} must not be empty")
    if not _IDENTIFIER_RE.match(cleaned):
        raise ValueError(
            f"{field_label} '{value}' must be snake_case (start with a lowercase letter "
            "and contain only lowercase letters, digits, and underscores)"
        )
    return cleaned


def validate_year_month(value: str, field_label: str = "year_month") -> str:
    """Validate and normalize a YYYY-MM string (e.g. '2026-11')."""
    if not isinstance(value, str):
        raise ValueError(f"{field_label} must be a YYYY-MM string (got {type(value).__name__})")
    cleaned = value.strip()
    if not _YEAR_MONTH_RE.match(cleaned):
        raise ValueError(
            f"{field_label} contains invalid year-month '{value}' "
            "(expected YYYY-MM, e.g. '2026-11')"
        )
    return cleaned


def expand_year_month_range(start_year_month: str, end_year_month: str) -> tuple[str, ...]:
    """Expand an inclusive YYYY-MM range across years into ordered YYYY-MM strings."""
    start = validate_year_month(start_year_month, "start_year_month")
    end = validate_year_month(end_year_month, "end_year_month")
    if start > end:
        raise ValueError(
            f"start_year_month ('{start}') must not be after end_year_month ('{end}')"
        )

    start_year, start_month = map(int, start.split("-"))
    end_year, end_month = map(int, end.split("-"))
    start_idx = start_year * 12 + (start_month - 1)
    end_idx = end_year * 12 + (end_month - 1)
    return tuple(f"{idx // 12:04d}-{(idx % 12) + 1:02d}" for idx in range(start_idx, end_idx + 1))


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ProjectConfig(_StrictModel):
    """Project-level metadata."""

    name: str = Field(min_length=1)
    version: str = Field(default="0.1.0", min_length=1)

    @field_validator("name")
    @classmethod
    def _check_name(cls, value: str) -> str:
        return _validate_identifier(value, "project.name")


class VolumePathsConfig(_StrictModel):
    """Relative subdirectories inside the Unity Catalog landing Volume."""

    ns_services: str = Field(default="ns_services", min_length=1)
    weather: str = Field(default="weather", min_length=1)
    snapshots: str = Field(default="snapshots", min_length=1)

    @field_validator("ns_services", "weather", "snapshots")
    @classmethod
    def _check_subpath(cls, value: str) -> str:
        cleaned = value.strip().strip("/")
        if not cleaned or ".." in cleaned.split("/"):
            raise ValueError(f"Invalid relative volume subpath: '{value}'")
        return cleaned


class DatabricksConfig(_StrictModel):
    """Unity Catalog coordinates for catalogs and landing Volumes."""

    catalog: str = Field(min_length=1)
    volume_schema: str = Field(min_length=1)
    volume_name: str = Field(min_length=1)
    volume_paths: VolumePathsConfig = Field(default_factory=VolumePathsConfig)

    @field_validator("catalog", "volume_schema", "volume_name")
    @classmethod
    def _check_uc_identifiers(cls, value: str, info: Any) -> str:
        return _validate_identifier(value, f"databricks.{info.field_name}")

    @property
    def volume_root(self) -> str:
        """Absolute Unity Catalog Volume root path."""
        return f"/Volumes/{self.catalog}/{self.volume_schema}/{self.volume_name}"

    def resolve_volume_path(self, subpath: str) -> str:
        """Resolve a relative subpath under the configured Unity Catalog Volume."""
        cleaned = subpath.strip("/")
        if not cleaned:
            return self.volume_root
        return f"{self.volume_root}/{cleaned}"


class SchemasConfig(_StrictModel):
    """Unity Catalog schema names for each logical pipeline layer."""

    bronze: str = Field(min_length=1)
    silver: str = Field(min_length=1)
    gold: str = Field(min_length=1)
    ops: str = Field(min_length=1)
    quarantine: str | None = Field(default=None)

    @field_validator("bronze", "silver", "gold", "ops")
    @classmethod
    def _check_required_schemas(cls, value: str, info: Any) -> str:
        return _validate_identifier(value, f"schemas.{info.field_name}")

    @field_validator("quarantine")
    @classmethod
    def _check_optional_quarantine(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _validate_identifier(value, "schemas.quarantine")


class TablesConfig(_StrictModel):
    """Logical Delta table names across Bronze, Silver, Gold, and Ops layers."""

    # Bronze
    bronze_services: str = "services"
    bronze_weather_hourly: str = "weather_hourly"
    # Silver
    silver_services: str = "services"
    silver_weather_hourly: str = "weather_hourly"
    silver_station_weather_map: str = "station_weather_map"
    # Gold
    gold_dim_station: str = "dim_station"
    gold_dim_date: str = "dim_date"
    gold_fact_stop_event: str = "fact_stop_event"
    gold_daily_summary_by_station: str = "daily_summary_by_station"
    gold_daily_summary_by_service: str = "daily_summary_by_service"
    gold_daily_summary_by_time_period: str = "daily_summary_by_time_period"
    gold_delay_rate_by_context: str = "delay_rate_by_context"
    # Ops
    ops_run_log: str = "run_log"
    ops_dq_results: str = "dq_results"
    ops_ingest_ledger: str = "ingest_ledger"

    @field_validator("*")
    @classmethod
    def _check_table_names(cls, value: str, info: Any) -> str:
        return _validate_identifier(value, f"tables.{info.field_name}")


class TimeWindowConfig(_StrictModel):
    """Local clock window represented as HH:MM start/end boundaries."""

    start: str
    end: str

    @field_validator("start", "end")
    @classmethod
    def _check_hhmm(cls, value: str, info: Any) -> str:
        if not _TIME_HHMM_RE.match(value):
            raise ValueError(f"{info.field_name} '{value}' must be in 24-hour HH:MM format")
        return value

    @model_validator(mode="after")
    def _check_ordering(self) -> TimeWindowConfig:
        if self.start >= self.end:
            raise ValueError(
                f"TimeWindow start ('{self.start}') must be strictly before end ('{self.end}')"
            )
        return self


class PipelineConfig(_StrictModel):
    """Domain and business-logic parameters for the train delay pipeline."""

    timezone: str = "Europe/Amsterdam"
    delay_threshold_minutes: int = Field(default=3, ge=0)
    morning_peak: TimeWindowConfig = Field(
        default_factory=lambda: TimeWindowConfig(start="06:30", end="09:00")
    )
    evening_peak: TimeWindowConfig = Field(
        default_factory=lambda: TimeWindowConfig(start="16:00", end="18:30")
    )
    weather_source: WeatherSourceName = "knmi"
    wilson_confidence_level: float = Field(default=0.95, gt=0.0, lt=1.0)
    ns_services_url_template: str = Field(
        default="https://opendata.rijdendetreinen.nl/public/services/services-{year_month}.csv.gz",
        min_length=1,
    )
    bronze_year_months: tuple[str, ...] = ()
    ns_services_columns: dict[str, str]
    ns_services_csv_options: dict[str, str]

    @field_validator("timezone")
    @classmethod
    def _check_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, KeyError, ValueError) as exc:
            raise ValueError(f"Unknown IANA timezone: '{value}'") from exc
        return value

    @field_validator("ns_services_url_template")
    @classmethod
    def _check_ns_services_url_template(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned or "{year_month}" not in cleaned:
            raise ValueError(
                "pipeline.ns_services_url_template must be non-empty and contain '{year_month}'"
            )
        return cleaned

    @field_validator("bronze_year_months")
    @classmethod
    def _check_bronze_year_months(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        return tuple(
            validate_year_month(raw_ym, "pipeline.bronze_year_months") for raw_ym in value
        )

    @field_validator("ns_services_columns")
    @classmethod
    def _check_ns_services_columns(cls, value: dict[str, str]) -> dict[str, str]:
        if not value:
            raise ValueError("pipeline.ns_services_columns must not be empty")
        validated: dict[str, str] = {}
        seen_targets: set[str] = set()
        for raw_col, bronze_col in value.items():
            if not raw_col.strip():
                raise ValueError("pipeline.ns_services_columns keys must not be empty")
            clean_target = _validate_identifier(
                bronze_col, f"pipeline.ns_services_columns['{raw_col}']"
            )
            if clean_target in seen_targets:
                raise ValueError(
                    f"pipeline.ns_services_columns has duplicate target column '{clean_target}'"
                )
            seen_targets.add(clean_target)
            validated[raw_col] = clean_target
        return validated

    @field_validator("ns_services_csv_options")
    @classmethod
    def _check_ns_services_csv_options(cls, value: dict[str, str]) -> dict[str, str]:
        if not value or any(not key.strip() for key in value):
            raise ValueError("pipeline.ns_services_csv_options must be a non-empty mapping")
        return value


class LoggingConfig(_StrictModel):
    """Structured logging configuration."""

    level: LogLevelName = "INFO"
    json_format: bool = False


class AppConfig(_StrictModel):
    """Root validated application configuration passed to every entrypoint."""

    project: ProjectConfig
    env: EnvironmentName
    databricks: DatabricksConfig
    schemas: SchemasConfig
    tables: TablesConfig = Field(default_factory=TablesConfig)
    pipeline: PipelineConfig
    logging: LoggingConfig = Field(default_factory=LoggingConfig)

    def schema_for(self, layer: LayerName) -> str:
        """Return the configured Unity Catalog schema name for a logical layer."""
        schema_name = getattr(self.schemas, layer)
        if schema_name is None:
            raise ConfigValidationError(
                f"Layer '{layer}' is not configured in schemas.{layer} for env '{self.env}'"
            )
        return schema_name

    def fqn(self, layer: LayerName, table_name: str) -> str:
        """Return a 3-part Unity Catalog table name (<catalog>.<schema>.<table>)."""
        validated_table = _validate_identifier(table_name, "table_name")
        return f"{self.databricks.catalog}.{self.schema_for(layer)}.{validated_table}"

    def table_fqn(self, table_key: str) -> str:
        """Resolve a TablesConfig attribute (e.g. 'bronze_services') to its 3-part UC name."""
        if not hasattr(self.tables, table_key):
            raise KeyError(f"Unknown table key: '{table_key}'")
        layer: LayerName | None = None
        for prefix in _LAYER_PREFIXES:
            if table_key.startswith(f"{prefix}_"):
                layer = prefix
                break
        if layer is None:
            raise ValueError(f"Table key '{table_key}' does not start with a known layer prefix")
        table_name = getattr(self.tables, table_key)
        return self.fqn(layer, table_name)


def default_config_dir() -> Path:
    """Return the repository-level conf/ directory."""
    env_override = os.environ.get("NS_DELAY_CONFIG_DIR")
    if env_override:
        return Path(env_override)
    # src/ns_delay/config/config.py -> repo root is 3 parents up from config/
    return Path(__file__).resolve().parents[3] / "conf"


def deep_merge(base: Mapping[str, Any], override: Mapping[str, Any]) -> dict[str, Any]:
    """Recursively merge two mappings without mutating either input."""
    merged: dict[str, Any] = {
        key: deep_merge(val, {}) if isinstance(val, Mapping) else val
        for key, val in base.items()
    }
    for key, val in override.items():
        existing = merged.get(key)
        if isinstance(existing, Mapping) and isinstance(val, Mapping):
            merged[key] = deep_merge(existing, val)
        elif isinstance(val, Mapping):
            merged[key] = deep_merge(val, {})
        else:
            merged[key] = val
    return merged


def load_yaml_file(path: Path) -> dict[str, Any]:
    """Load a YAML mapping from disk, raising clear ConfigError subclasses on failure."""
    if not path.is_file():
        raise ConfigFileNotFoundError(f"Configuration file not found: {path}")
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ConfigValidationError(f"Invalid YAML syntax in {path}: {exc}") from exc

    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        raise ConfigValidationError(
            f"Configuration file {path} must contain a YAML mapping at top level, "
            f"got {type(raw).__name__}"
        )
    return dict(raw)


def _format_validation_errors(exc: ValidationError) -> str:
    lines: list[str] = []
    for err in exc.errors():
        loc = ".".join(str(part) for part in err.get("loc", ())) or "<root>"
        msg = err.get("msg", "Invalid value")
        lines.append(f"  - {loc}: {msg}")
    return "Configuration validation failed:\n" + "\n".join(lines)


def load_config(
    env: str | None = None,
    config_dir: Path | str | None = None,
    overrides: Mapping[str, Any] | None = None,
) -> AppConfig:
    """Load and validate AppConfig from conf/base.yml + conf/<env>.yml + runtime overrides.

    Args:
        env: Environment name (e.g. 'dev', 'prod'). Falls back to NS_DELAY_ENV if omitted.
        config_dir: Directory containing base.yml and <env>.yml. Defaults to repo conf/.
        overrides: Optional nested mapping applied last (e.g. Databricks Job parameters).

    Returns:
        A frozen, validated AppConfig instance.

    Raises:
        ConfigFileNotFoundError: If base.yml or the requested <env>.yml does not exist.
        ConfigValidationError: If YAML parsing or Pydantic validation fails.
    """
    resolved_dir = Path(config_dir) if config_dir is not None else default_config_dir()
    merged = load_yaml_file(resolved_dir / "base.yml")

    resolved_env = env if env is not None else os.environ.get("NS_DELAY_ENV")
    if resolved_env is not None and resolved_env.strip():
        env_path = resolved_dir / f"{resolved_env.strip()}.yml"
        env_data = load_yaml_file(env_path)
        merged = deep_merge(merged, env_data)

    if overrides:
        merged = deep_merge(merged, overrides)

    try:
        return AppConfig.model_validate(merged)
    except ValidationError as exc:
        raise ConfigValidationError(_format_validation_errors(exc)) from exc
