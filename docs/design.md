# `ns_delay` — Technical Design Document (v1)

> **Status**: v1 (Block `#1` — Repo Skeleton, Naming Conventions & Config Layer; updated after Block `#2` platform verification).
> Unity Catalog coordinates (`ns_delay_dev` catalog, clean `bronze`/`silver`/`gold`/`ops` schemas, `/Volumes/ns_delay_dev/bronze/raw_files`), multi-catalog support in Databricks Free Edition, outbound NS/KNMI access, Databricks Secrets (`ns-delay`), 100% free-tier operation, and Lakebase smoke test are verified in **Block `#2`** (`docs/feasibility.md`).

## 1. Architecture Overview

**Product**: *Will my train get delayed?* — historical NS train delay risk analytics and public dashboard built on 100% free-tier tooling (Databricks Free Edition, Unity Catalog Volumes + Delta tables, Databricks Asset Bundles, Lakebase, GitHub Actions, and free NS + KNMI/Open-Meteo datasets).

### Package-First Principle

- All business logic lives inside the installable Python package `src/ns_delay/`.
- Databricks Asset Bundles sync `src/` and `conf/` to the workspace (`#3`).
- Databricks Jobs execute a thin launcher notebook (`notebooks/run_config.py`, created in `#3`) that only parses job widgets/parameters, updates `sys.path`, loads `AppConfig`, and invokes a package entrypoint. **Notebooks contain zero business logic.**
- Every pipeline entrypoint conforms to one uniform contract (`src/ns_delay/entrypoints/base.py`):
  ```python
  def run(config: AppConfig) -> RunResult: ...
  ```

### Repository Layout

```text
.
├── conf/                       # Declarative YAML configs (base.yml + <env>.yml)
├── docs/                       # Architecture, feasibility, specs, reconciliation, ADRs
├── notebooks/                  # Thin Databricks launcher notebook only (added in #3)
├── resources/                  # Databricks Asset Bundle resource definitions (added in #3)
├── src/ns_delay/
│   ├── config/                 # AppConfig Pydantic schema, YAML loader & validator
│   ├── ingestion/              # Bronze CSV & weather ingestion + backfill logic
│   ├── transform/              # Pure Silver & Gold transformation logic
│   ├── quality/                # Data quality checks, reconciliation & rule runner
│   ├── utils/                  # Logging & pure shared helpers
│   └── entrypoints/            # Uniform run(config) -> RunResult job entrypoints
├── tests/                      # Unit & integration test suite (pytest)
└── pyproject.toml              # Package metadata, pytest & ruff settings
```

---

## 2. Module Dependency Direction ("Who Can Import Whom")

Internal imports inside `src/ns_delay/` are **strictly one-way** and enforced automatically by `tests/test_config.py`:

```text
entrypoints ──► {config, ingestion, transform, quality, utils}
ingestion   ──► {config, utils}
transform   ──► {config, utils}
quality     ──► {config, utils}
config      ──► (stdlib, pydantic, pyyaml ONLY — no ns_delay subpackages)
utils       ──► (stdlib, logging, pure helpers ONLY — no ns_delay subpackages)
```

| Module | Allowed `ns_delay.*` Imports | Forbidden `ns_delay.*` Imports |
| :----- | :--------------------------- | :----------------------------- |
| `config` | `ns_delay.config` (self only) | `entrypoints`, `ingestion`, `transform`, `quality`, `utils` |
| `utils` | `ns_delay.utils` (self only) | `entrypoints`, `ingestion`, `transform`, `quality`, `config` |
| `ingestion` | `config`, `utils`, `ingestion` | `entrypoints`, `transform`, `quality` |
| `transform` | `config`, `utils`, `transform` | `entrypoints`, `ingestion`, `quality` |
| `quality` | `config`, `utils`, `quality` | `entrypoints`, `ingestion`, `transform` |
| `entrypoints` | `config`, `ingestion`, `transform`, `quality`, `utils`, `entrypoints` | *(top orchestration layer)* |

### Rules
1. Never import `entrypoints` from any lower layer.
2. Keep `transform` and `quality` functions pure and unit-testable without requiring a live Databricks cluster.
3. Never hardcode Unity Catalog catalog/schema/table/volume names or secrets in Python code; always pass `AppConfig`.

---

## 3. Naming Conventions ("What Tables & Paths Are Named")

### Identifier Standard
- All Unity Catalog catalogs, schemas, volumes, tables, and columns use **`snake_case`** matching `^[a-z][a-z0-9_]*$`.
- Fully qualified Delta tables always use 3-part Unity Catalog names resolved via `config.table_fqn("<key>")` or `config.fqn("<layer>", "<table>")`:
  ```text
  <catalog>.<schema>.<table>
  ```

### Environment Isolation Strategy
- Databricks Free Edition is **single workspace, multi-catalog supported** (verified in Block `#2`).
- Environments are isolated at the **Unity Catalog catalog level** configured in `conf/<env>.yml`:
  - `dev` (`conf/dev.yml`): `ns_delay_dev` (e.g., `ns_delay_dev.bronze.*`, `ns_delay_dev.silver.*`, `ns_delay_dev.gold.*`, `ns_delay_dev.ops.*`)
  - `prod` (future `conf/prod.yml`, Stage F / `#37`): `ns_delay_prod` (e.g., `ns_delay_prod.bronze.*`, `ns_delay_prod.silver.*`, `ns_delay_prod.gold.*`, `ns_delay_prod.ops.*`)
- Logical layer schemas stay clean and identical across catalogs: **`bronze`**, **`silver`**, **`gold`**, **`ops`** (and optional **`quarantine`** in `#46`), inherited from `conf/base.yml`.
- Catalogs are provisioned with `CREATE CATALOG IF NOT EXISTS ns_delay_dev` (and `CREATE CATALOG IF NOT EXISTS ns_delay_prod` in Stage F) using Databricks Free Edition default managed storage.
- Table names stay identical across environments (e.g., `ns_delay_dev.bronze.services` / `ns_delay_prod.bronze.services`, `fact_stop_event`, `run_log`).

### Unity Catalog Volume Conventions
- Root path: `/Volumes/<catalog>/<volume_schema>/<volume_name>` (`/Volumes/ns_delay_dev/bronze/raw_files` in `dev`; `/Volumes/ns_delay_prod/bronze/raw_files` in `prod`, finalized in `#2`).
- **Serverless staging rule (`#2`)**: Databricks Free Edition serverless compute disallows local `/tmp` staging; downloads and archive extraction must stream directly into Unity Catalog Volume paths.
- Subdirectories (configured under `databricks.volume_paths`):
  - `ns_services/` — monthly NS train CSV files (final file naming convention confirmed in `#5`, e.g., `services-YYYY-MM.csv` or `.csv.gz`).
  - `weather/` — raw KNMI hourly weather downloads (`#9`; Open-Meteo fallback).
  - `snapshots/` — exported Gold Parquet snapshots for v1.0 dashboard & Lakebase auto-suspend fallback (`#16`, `#29`).

### Draft Table Inventory

Resolved 3-part Unity Catalog names follow `<catalog>.<layer>.<table>` (e.g., `ns_delay_dev.bronze.services`, `ns_delay_dev.gold.fact_stop_event` in `dev`; `ns_delay_prod.<layer>.<table>` in `prod`):

| Layer | Logical Key (`tables.*`) | Table Name | Planned Block | Purpose / Grain |
| :---- | :----------------------- | :--------- | :------------ | :-------------- |
| `bronze` | `bronze_services` | `services` | `#6` | Raw NS monthly train service/stop CSV rows + `source_file`, `ingest_month`, `ingested_at`; partitioned/replaced by `ingest_month`. |
| `bronze` | `bronze_weather_hourly` | `weather_hourly` | `#9` | Raw hourly weather observations covering the train date range. |
| `silver` | `silver_services` | `services` | `#7`, `#8`, `#34` | Typed, UTC-normalized (DST-safe), deduplicated train stops with derived delay & cancellation flags. |
| `silver` | `silver_weather_hourly` | `weather_hourly` | `#10`, `#44` | Cleaned hourly weather in standardized units and UTC (v1.0: precipitation + wind; `#44`: full features). |
| `silver` | `silver_station_weather_map` | `station_weather_map` | `#10` | Nearest-neighbor Haversine mapping from each NS train station to a weather station. |
| `gold` | `gold_dim_station` | `dim_station` | `#14` | Station dimension (normalized code, name, coordinates, matched weather station). |
| `gold` | `gold_dim_date` | `dim_date` | `#14` | Calendar dimension (date key, day of week, weekday/weekend/holiday type). |
| `gold` | `gold_fact_stop_event` | `fact_stop_event` | `#15` | Core fact table — grain: one train service stopping once at one station, joined to hourly weather and dimension keys. |
| `gold` | `gold_daily_summary_by_station` | `daily_summary_by_station` | `#16` | Daily delay & cancellation rollups per station. |
| `gold` | `gold_daily_summary_by_service` | `daily_summary_by_service` | `#16` | Daily delay & cancellation rollups per train service. |
| `gold` | `gold_daily_summary_by_time_period` | `daily_summary_by_time_period` | `#16` | Daily delay patterns by time period (morning peak, evening peak, off-peak). |
| `gold` | `gold_delay_rate_by_context` | `delay_rate_by_context` | `#16` | Context delay risk stats (`station × time_period × day_type × weather_bucket` + fallback granularities) with Wilson CI; synced to Lakebase in `#28`. |
| `ops` | `ops_run_log` | `run_log` | `#3`, `#31` | Job execution audit (`run_id`, `job`, `env`, `params`, `status`, `started_at`, `finished_at`, row counts, errors). |
| `ops` | `ops_dq_results` | `dq_results` | `#11`, `#30`, `#36` | Data quality check outcomes per table/rule/run. |
| `ops` | `ops_ingest_ledger` | `ingest_ledger` | `#33` | File-level incremental ingestion ledger (`file_name`, `checksum`, `row_count`, `status`, `processed_at`). |
| `quarantine` | *(optional)* | `<source_table>` | `#46` | Violating rows with failure reasons when quarantine routing is enabled. |

---

## 4. Configuration Design ("Where Config Lives")

### File Location & Layering Order
All non-secret configuration lives in `conf/` as YAML files, merged in ascending precedence:

1. **`conf/base.yml`** — shared cross-environment defaults (project metadata, clean logical layer schemas `bronze`/`silver`/`gold`/`ops`, logical table names, Volume subpaths, domain parameters, logging defaults). Deliberately omits environment-specific required fields (`env`, `databricks.catalog`, `databricks.volume_schema`, `databricks.volume_name`) so running without an explicit environment fails fast.
2. **`conf/<env>.yml`** (e.g., `conf/dev.yml`) — environment overlay supplying `env`, environment-specific Unity Catalog coordinates (`databricks.catalog`, `volume_schema`, `volume_name`), and env-specific overrides (such as log level). Clean layer schemas (`bronze`, `silver`, `gold`, `ops`) are inherited from `conf/base.yml`.
3. **Runtime `overrides`** (optional Python mapping passed to `load_config(..., overrides=...)`) — allows Databricks Job parameters or tests to override individual keys cleanly without mutating YAML files.

### Environment Variables
- `NS_DELAY_ENV`: default environment name used by `load_config()` when `env` is not passed explicitly.
- `NS_DELAY_CONFIG_DIR`: optional override for the `conf/` directory path (useful in tests or workspace bundle execution).
- **Secrets policy**: Secrets and credentials must **never** be stored in `conf/*.yml` or committed to git. Use Databricks Secrets (`ns-delay` scope, verified in `#2`) for workspace jobs, GitHub Actions Secrets (`#32`) for CI/CD, and Streamlit Secrets (`#19`, `#29`) for the public dashboard. Local `.env*` and `*.local.yml` files are gitignored.

### Config Key Reference (`AppConfig`)

| Key Path | Type | Required | Source (`base` / `env`) | Description |
| :------- | :--- | :------- | :---------------------- | :---------- |
| `project.name` | `str` (snake_case) | Yes | `base.yml` | Package/project identifier (`ns_delay`). |
| `project.version` | `str` | Default `"0.1.0"` | `base.yml` | Semantic version of the pipeline config/package. |
| `env` | `"dev" \| "prod" \| "test"` | Yes | `<env>.yml` | Target execution environment. |
| `databricks.catalog` | `str` (snake_case) | Yes | `<env>.yml` | Unity Catalog catalog name (`ns_delay_dev` in `dev`, `ns_delay_prod` in `prod`; finalized in `#2`). |
| `databricks.volume_schema` | `str` (snake_case) | Yes | `<env>.yml` | Schema hosting the raw landing Volume (`bronze`). |
| `databricks.volume_name` | `str` (snake_case) | Yes | `<env>.yml` | Unity Catalog Volume name (`raw_files`). |
| `databricks.volume_paths.*` | `str` (relative paths) | Defaults set | `base.yml` | Subpaths (`ns_services`, `weather`, `snapshots`) under `volume_root`. |
| `schemas.{bronze,silver,gold,ops}` | `str` (snake_case) | Yes | `base.yml` (overridable in `<env>.yml`) | Target Unity Catalog schema per logical layer (`bronze`, `silver`, `gold`, `ops`). |
| `schemas.quarantine` | `str \| null` | Optional (`None`) | `<env>.yml` (`#46`) | Optional quarantine schema name. |
| `tables.*` | `str` (snake_case) | Defaults set | `base.yml` | Logical Delta table names (see inventory above). |
| `pipeline.timezone` | IANA `str` | Default `"Europe/Amsterdam"` | `base.yml` | Local railway timezone used for DST-safe UTC conversion & peak flags. |
| `pipeline.delay_threshold_minutes` | `int >= 0` | Default `3` | `base.yml` | Threshold in minutes for classifying a stop as delayed (`#8`). |
| `pipeline.morning_peak.{start,end}` | `HH:MM` | Default `06:30`–`09:00` | `base.yml` | Morning peak window (`#14`). |
| `pipeline.evening_peak.{start,end}` | `HH:MM` | Default `16:00`–`18:30` | `base.yml` | Evening peak window (`#14`). |
| `pipeline.weather_source` | `"knmi" \| "open_meteo"` | Default `"knmi"` | `base.yml` | Weather provider (`knmi` confirmed in `#2`; `open_meteo` fallback; ingested in `#9`). |
| `pipeline.wilson_confidence_level` | `0 < float < 1` | Default `0.95` | `base.yml` | Confidence level for Wilson intervals (`#16`). |
| `logging.level` | Log level string | Default `"INFO"` | `base.yml` / `<env>.yml` | Standard Python log level. |
| `logging.json_format` | `bool` | Default `false` | `base.yml` | Toggle structured JSON logs (`#3`). |

### Validation Guarantees
- All config models use `ConfigDict(extra="forbid", frozen=True)`: unknown keys fail immediately (preventing silent YAML typos) and loaded configs are immutable.
- Missing files raise `ConfigFileNotFoundError`; schema/type/missing-field errors raise `ConfigValidationError` with every dotted field path listed clearly.
