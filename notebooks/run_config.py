# Databricks notebook source
"""Thin Databricks Job launcher for ns_delay package entrypoints.

Zero business logic belongs in this notebook. It only:
1. Reads job/notebook widget parameters (`env`, `entrypoint`, `bundle_root`,
   `config_dir`, `params_json`).
2. Adds the synced bundle's `src/` directory to `sys.path`.
3. Loads validated `AppConfig` from `conf/`.
4. Invokes `ns_delay.entrypoints.runner.execute_entrypoint` (which handles
   logging setup, `ops.run_log` persistence, and fail-loud error propagation).
"""

# COMMAND ----------

from __future__ import annotations

import os
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any


def _get_widget(name: str, default: str, label: str) -> str:
    dbutils_obj = globals().get("dbutils")
    if dbutils_obj is not None:
        dbutils_obj.widgets.text(name, default, label)
        return str(dbutils_obj.widgets.get(name)).strip()
    return os.environ.get(f"NS_DELAY_{name.upper()}", default).strip()


def _find_repo_root(explicit_root: str) -> Path:
    candidates: list[Path] = []
    if explicit_root:
        raw_path = Path(explicit_root)
        candidates.append(raw_path)
        if not explicit_root.startswith("/Workspace"):
            candidates.append(Path("/Workspace") / explicit_root.lstrip("/"))

    for candidate in candidates:
        if (candidate / "src" / "ns_delay").is_dir():
            return candidate.resolve()

    cwd = Path.cwd().resolve()
    for directory in (cwd, *cwd.parents):
        if (directory / "src" / "ns_delay").is_dir():
            return directory

    raise FileNotFoundError(
        f"Unable to locate ns_delay bundle root (bundle_root='{explicit_root}', cwd='{cwd}')"
    )


def extract_config_overrides(params: Mapping[str, Any]) -> dict[str, Any]:
    """Extract allowlisted runtime config overrides from parsed params_json."""
    raw_year_months = params.get("year_months")
    raw_start = params.get("start_year_month")
    raw_end = params.get("end_year_month")

    has_year_months = raw_year_months is not None and not (
        isinstance(raw_year_months, str) and not raw_year_months.strip()
    )
    has_start = raw_start is not None and not (
        isinstance(raw_start, str) and not raw_start.strip()
    )
    has_end = raw_end is not None and not (
        isinstance(raw_end, str) and not raw_end.strip()
    )

    if has_year_months and (has_start or has_end):
        raise ValueError(
            "params_json cannot combine 'year_months' with "
            "'start_year_month'/'end_year_month'"
        )
    if has_start != has_end:
        raise ValueError(
            "params_json requires both 'start_year_month' and 'end_year_month' together"
        )

    if has_start and has_end:
        from ns_delay.config.config import expand_year_month_range

        return {
            "pipeline": {
                "bronze_year_months": list(expand_year_month_range(raw_start, raw_end))
            }
        }

    if not has_year_months:
        return {}

    if isinstance(raw_year_months, str):
        year_months = [part.strip() for part in raw_year_months.split(",") if part.strip()]
    elif isinstance(raw_year_months, list):
        if not all(isinstance(item, str) for item in raw_year_months):
            raise ValueError("params_json 'year_months' list entries must be strings")
        year_months = [item.strip() for item in raw_year_months]
    else:
        raise ValueError(
            "params_json 'year_months' must be a list of YYYY-MM strings "
            "or a comma-separated string"
        )

    return {"pipeline": {"bronze_year_months": year_months}}


# COMMAND ----------


def _run_launcher() -> None:
    env = _get_widget("env", "dev", "Environment (dev/prod)")
    entrypoint = _get_widget("entrypoint", "smoke_test", "Entrypoint module name")
    bundle_root_param = _get_widget("bundle_root", "", "Synced bundle root path (optional)")
    config_dir_param = _get_widget("config_dir", "", "Config directory path (optional)")
    params_json_param = _get_widget("params_json", "{}", "Runtime JSON parameters (optional)")

    repo_root = _find_repo_root(bundle_root_param)
    src_dir = str(repo_root / "src")
    if src_dir not in sys.path:
        sys.path.insert(0, src_dir)

    from ns_delay.config import load_config
    from ns_delay.entrypoints.runner import execute_entrypoint, parse_params_json

    resolved_config_dir = config_dir_param or str(repo_root / "conf")
    parsed_params = parse_params_json(params_json_param)
    config_overrides = extract_config_overrides(parsed_params)
    config = load_config(
        env=env,
        config_dir=resolved_config_dir,
        overrides=config_overrides or None,
    )

    spark_session: Any = globals().get("spark")
    result = execute_entrypoint(
        entrypoint,
        config,
        params=parsed_params,
        spark=spark_session,
    )

    dbutils_obj = globals().get("dbutils")
    if dbutils_obj is not None:
        dbutils_obj.notebook.exit(result.model_dump_json())
    else:
        print(result.model_dump_json())


if __name__ == "__main__":
    _run_launcher()
