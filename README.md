# NS Train Delay Data Pipeline (`ns_delay`)

> **Stage A README (Block `#4`)** — Initial developer, CI, and deployment guide. The full v1.0 README (architecture diagram, data dictionary, backfill guide, and project roadmap) will be published in Block `#20`.

## Overview

**Will my train get delayed?** (`ns_delay`) is a historical NS train delay and weather analytics data engineering pipeline built on 100% free-tier tooling:

- **Compute & Storage**: Databricks Free Edition (Serverless Jobs) and Unity Catalog (Volumes + Delta Lake tables)
- **Environment Isolation**: Multi-catalog isolation within a single workspace — `ns_delay_dev` (`dev`) and `ns_delay_prod` (`prod`), each with `bronze`, `silver`, `gold`, and `ops` schemas
- **Package-First Architecture**: All pipeline logic lives in `src/ns_delay/`; Databricks Jobs invoke a thin launcher notebook (`notebooks/run_config.py`) with zero business logic
- **Deployment & CI**: Databricks Asset Bundles (`databricks.yml`, `resources/*.yml`) and GitHub Actions (`.github/workflows/ci.yml`)

## Repository Layout

```text
.
├── .github/workflows/ci.yml   # GitHub Actions CI (lint, test, bundle validate)
├── Makefile                   # Local workflow & one-command DAB deploy
├── databricks.yml             # Databricks Asset Bundle config (dev & prod targets)
├── pyproject.toml             # Package metadata, pytest & ruff configuration
├── conf/                      # Declarative YAML configs (base.yml + dev.yml)
├── docs/                      # Design docs, feasibility verification, and ADRs
├── notebooks/
│   └── run_config.py          # Thin Databricks job launcher (zero business logic)
├── resources/
│   └── jobs.yml               # Databricks Asset Bundle job definitions
├── src/ns_delay/              # Core Python package (config, ingestion, transform, quality, utils, entrypoints)
└── tests/                     # pytest unit test suite
```

## Prerequisites

- **Python** `>= 3.11`
- **Databricks CLI** installed and authenticated to your Databricks Free Edition workspace (`databricks auth login`, storing your profile in `~/.databrickscfg`)

## Quickstart & Commands

### 1. Local Setup

```bash
pip install -e ".[dev]"
```

### 2. Local Checks

```bash
make lint       # Run Ruff linter across the repo (ruff check .)
make test       # Run pytest unit tests (pytest -v)
make validate   # Run strict DAB validation for ENV (default: dev)
make check      # Run lint, test, and validate in sequence
```

### 3. One-Command Deploy

```bash
make deploy                # Validate and deploy Databricks Asset Bundle to dev (default)
make deploy ENV=prod       # Validate and deploy to prod (once conf/prod.yml is added in Stage F)
```

### 4. Smoke Test Job

```bash
make run-smoke             # Trigger ns_delay_smoke_test in dev and write an audit row to ns_delay_dev.ops.run_log
```

Run `make help` at any time to list all targets and defaults (`ENV`, `RUFF`, `PYTEST`, `DATABRICKS`).

## Continuous Integration (CI)

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs automatically on every `push` (all branches) and on `pull_request` targeting `main`:

1. **Lint**: `ruff check .` (checks `src/`, `tests/`, and `notebooks/run_config.py`; excludes exploratory `notebooks/*.ipynb`)
2. **Unit Tests**: `pytest -v`
3. **Bundle Validation**: `databricks bundle validate -t dev --strict` and `databricks bundle validate -t prod --strict` using the `DATABRICKS_TOKEN` GitHub Repository Secret

> CI performs **validation only** — automated deployment from CI is intentionally deferred to Block `#32`. Never commit secrets or workspace tokens to the repository.

## Documentation

- [`docs/design.md`](docs/design.md) — Architecture overview, module dependency direction, naming conventions, and configuration contract
- [`docs/feasibility.md`](docs/feasibility.md) — Block `#2` Databricks Free Edition platform and data source feasibility verdicts
- [`docs/ADR/`](docs/ADR/) — Architecture Decision Records
