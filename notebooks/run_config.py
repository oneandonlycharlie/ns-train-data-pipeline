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


env = _get_widget("env", "dev", "Environment (dev/prod)")
entrypoint = _get_widget("entrypoint", "smoke_test", "Entrypoint module name")
bundle_root_param = _get_widget("bundle_root", "", "Synced bundle root path (optional)")
config_dir_param = _get_widget("config_dir", "", "Config directory path (optional)")
params_json_param = _get_widget("params_json", "{}", "Runtime JSON parameters (optional)")

repo_root = _find_repo_root(bundle_root_param)
src_dir = str(repo_root / "src")
if src_dir not in sys.path:
    sys.path.insert(0, src_dir)

# COMMAND ----------

from ns_delay.config import load_config  # noqa: E402
from ns_delay.entrypoints.runner import execute_entrypoint, parse_params_json  # noqa: E402

resolved_config_dir = config_dir_param or str(repo_root / "conf")
parsed_params = parse_params_json(params_json_param)
config = load_config(env=env, config_dir=resolved_config_dir)

spark_session: Any = globals().get("spark")
result = execute_entrypoint(
    entrypoint,
    config,
    params=parsed_params,
    spark=spark_session,
)

# COMMAND ----------

dbutils_obj = globals().get("dbutils")
if dbutils_obj is not None:
    dbutils_obj.notebook.exit(result.model_dump_json())
else:
    print(result.model_dump_json())
