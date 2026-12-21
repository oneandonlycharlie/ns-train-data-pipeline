"""Shared pytest fixtures for ns_delay tests."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml

from ns_delay.config import AppConfig, load_config

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def repo_root() -> Path:
    """Return the absolute path to the repository root."""
    return REPO_ROOT


@pytest.fixture(scope="session")
def conf_dir(repo_root: Path) -> Path:
    """Return the repository's real conf/ directory."""
    return repo_root / "conf"


@pytest.fixture
def dev_config(conf_dir: Path) -> AppConfig:
    """Return the validated AppConfig loaded from conf/base.yml + conf/dev.yml."""
    return load_config(env="dev", config_dir=conf_dir)


@pytest.fixture
def make_config_dir(tmp_path: Path) -> Callable[[dict[str, Any], dict[str, Any] | None], Path]:
    """Factory fixture that writes temporary base.yml and optional dev.yml files."""

    def _factory(
        base_data: dict[str, Any],
        env_data: dict[str, Any] | None = None,
        env_name: str = "dev",
    ) -> Path:
        cfg_dir = tmp_path / "conf"
        cfg_dir.mkdir(parents=True, exist_ok=True)
        (cfg_dir / "base.yml").write_text(yaml.safe_dump(base_data), encoding="utf-8")
        if env_data is not None:
            (cfg_dir / f"{env_name}.yml").write_text(yaml.safe_dump(env_data), encoding="utf-8")
        return cfg_dir

    return _factory
