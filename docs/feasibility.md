# `ns_delay` — Platform & Data Source Feasibility Verification (Block `#2`)

> **Status**: Complete (verified on Databricks Free Edition, December 2026).
> **Purpose**: Confirm that the entire 100% free-tier architecture planned in `docs/design.md` and `Project-plan.md` works on Databricks Free Edition before committing to Databricks Asset Bundles (`#3`), ingestion (`#6`, `#9`), and Lakebase serving (`#26`–`#29`).

## 1. Executive Summary

All five Block `#2` verification items **passed** on Databricks Free Edition. No architectural blockers were found; platform characteristics discovered during verification (serverless `/tmp` staging restriction and Lakebase 5-minute auto-suspend) are captured as explicit engineering guardrails and fallback rules below.

| # | Feasibility Item | Verdict | Key Evidence | Primary Design Impact |
| :- | :--------------- | :------ | :----------- | :-------------------- |
| 1 | **Outbound Internet Access** (NS & KNMI) | **Pass** | `notebooks/Train_data_connection_test.ipynb` streamed NS monthly archive (`rijdendetreinen.nl`) and KNMI hourly observations (`cdn.knmi.nl`) over HTTPS from serverless compute; live execution confirmed by owner. | Confirm **KNMI** (`weather_source: knmi`) as primary weather source with **Open-Meteo** as fallback; download directly via Python `requests` inside pipeline jobs. |
| 2 | **Unity Catalog Volume Upload & Storage** | **Pass** | `notebooks/Train_data_connection_test.ipynb` wrote and extracted 1 month of NS CSV (`2026-11`) and decade KNMI `.txt` directly in a UC Volume; live execution confirmed by owner with no blocking platform limits. | Serverless compute disallows local `/tmp` staging — ingestion (`#6`, `#9`) must stream directly into `/Volumes/ns_delay_dev/bronze/raw_files/...` and clean up temporary archives (or read `.csv.gz` directly in Spark). |
| 3 | **Databricks Secrets (Create & Read)** | **Pass** | `notebooks/Secret_test.ipynb` read `dbutils.secrets.get(scope="ns-delay", key="test_key")` with Databricks redaction (`[REDACTED]`) and verified length; live execution confirmed by owner. | Store future workspace credentials (e.g., Lakebase / alerting secrets) in Databricks Secrets (`ns-delay` scope); never commit secrets to `conf/*.yml` or git. |
| 4 | **100% Free-Tier Chain** | **Pass** | Manually verified by owner: full workflow runs on Databricks Free Edition with **no AWS/Azure/GCP account and no credit card**, and **multiple catalogs are supported** within the single workspace. | Databricks Free Edition is **single workspace, multi-catalog supported**; isolate `dev` vs. `prod` at the catalog level (`ns_delay_dev` vs. `ns_delay_prod`) with clean schemas (`bronze`, `silver`, `gold`, `ops`). |
| 5 | **Lakebase Smoke Test** | **Pass** | Owner created a Lakebase project in Databricks Free Edition (Postgres 18, 1 CU), auto-suspend enabled by default, supporting OAuth token and native Postgres password roles. | Use a read-only native Postgres password role for external apps (deep-tested in `#26`); implement connection retries, cold-start timeout handling, and Parquet snapshot fallback (`#16`, `#29`, AI `#20`) due to 5-minute auto-suspend. |

> **Evidence note on notebook outputs**: Both verification notebooks (`notebooks/Train_data_connection_test.ipynb` and `notebooks/Secret_test.ipynb`) were synced from Databricks Git Folders, which strips cell outputs (`"outputs": []`) by default on push. Live execution in Databricks Free Edition (Serverless Environment v6) was confirmed passing by the project owner for Tasks 1–3.

---

## 2. Detailed Verification Findings

### Task 1: Outbound Internet Access (NS Train Archive & Weather Data)

- **Verdict**: `Pass`
- **Verification artifact**: `notebooks/Train_data_connection_test.ipynb`
- **Endpoints verified**:
  1. **NS monthly train services archive** (`rijdendetreinen.nl` open data):
     - URL template: `https://opendata.rijdendetreinen.nl/public/services/services-{month}.csv.gz`
     - Tested month: `2026-11` (`services-2026-11.csv.gz`), fetched via `requests.get(url, stream=True, timeout=120)`.
     - No API key or authentication required.
  2. **KNMI hourly weather observations (`uurgegevens`)**:
     - Tested URL: `https://cdn.knmi.nl/knmi/map/page/klimatologie/gegevens/uurgegevens/uurgeg_209_2021-2030.zip` (station `209` — Lelystad, decade `2021-2030`), fetched via `requests.get(url, stream=True, timeout=120)`.
     - Archive contains `uurgeg_209_2021-2030.txt` (plain-text CSV with a ~60-line comment header) plus a metadata readme; no API key or authentication required.
- **Weather source decision**:
  - **Primary**: **KNMI (`knmi`)** — matches `pipeline.weather_source: knmi` in `conf/base.yml`. Directly accessible over HTTPS from Databricks Free Edition serverless compute and provides authoritative Dutch station-level hourly observations.
  - **Fallback**: **Open-Meteo (`open_meteo`)** — already supported as a valid `pipeline.weather_source` option in `src/ns_delay/config/config.py` should KNMI CDN availability, station coordinate coverage, or header format complexity create issues in Block `#9`.
- **Design impact & operational fallback**:
  - Ingestion modules (`#6`, `#9`) can pull source archives directly from within Databricks Jobs using `requests` streaming with idempotent skip-if-exists checks.
  - **Fallback if outbound HTTP is ever throttled or unavailable**: Fetch archives externally (local workstation or GitHub Actions runner) and upload to the Unity Catalog Volume via Databricks CLI (`databricks fs cp`).
  - *Minor test-notebook note*: `notebooks/Train_data_connection_test.ipynb` uses `gzip.open(...)` in Cell 3 without `import gzip` in Cell 1; production ingestion code in `src/ns_delay/ingestion/` (`#6`) will include explicit imports and unit tests.

### Task 2: Unity Catalog Volume Upload & Storage

- **Verdict**: `Pass`
- **Verification artifact**: `notebooks/Train_data_connection_test.ipynb`
- **Evidence**:
  - Successfully created subdirectories, streamed `.csv.gz` and `.zip` archives directly into a Unity Catalog Volume, decompressed them to `.csv` / `.txt` in place, removed the temporary compressed archives, and listed files via `dbutils.fs.ls(...)`.
  - No extra blocking storage or file-size limits were encountered for a full month of NS train data or a decade of single-station KNMI hourly data.
  - *Note*: The ad-hoc smoke-test notebook wrote to an existing scratch volume path (`/Volumes/main/ns_train/source/{train,weather}`); final pipeline coordinates are standardized in Section 3 below.
- **Platform constraint observed**:
  - **No local `/tmp` staging on serverless compute**: As documented directly in `Train_data_connection_test.ipynb`, local filesystem staging (`/tmp`) is not permitted on Databricks serverless compute (only `/Workspace` and Unity Catalog `/Volumes/...` are writable).
- **Design impact & operational fallbacks**:
  - All ingestion downloaders (`#6`, `#9`) must write and extract directly under `config.databricks.resolve_volume_path(...)` rather than using local `/tmp` directories.
  - **Storage-efficiency fallback**: If multi-year backfill approaches Free Edition workspace storage limits, Spark natively reads `.csv.gz` files directly without decompressing to plain `.csv` — keeping raw archives gzipped cuts Volume footprint by ~75–85%. Exact monthly CSV sizes and row counts will be recorded during source profiling in Block `#5` (`docs/source_data_notes.md`).
  - **Upload fallback**: If browser UI uploads ever hit UI file-size caps during manual ad-hoc loads, use programmatic Volume streaming or Databricks CLI `databricks fs cp`.

### Task 3: Databricks Secrets Create & Read

- **Verdict**: `Pass`
- **Verification artifact**: `notebooks/Secret_test.ipynb`
- **Evidence**:
  - Verified creating a Databricks secret scope (`ns-delay`) and key (`test_key`) and reading it from a notebook via:
    ```python
    val = dbutils.secrets.get(scope="ns-delay", key="test_key")
    ```
  - Verified Databricks automatic log redaction (`print(val)` -> `[REDACTED]`) and confirmed non-empty retrieval via `print(len(val))`. No secret values are committed to git or recorded in docs.
- **Design impact & operational fallbacks**:
  - In-workspace jobs can safely retrieve future credentials (e.g., Lakebase connection credentials or webhook URLs) through `dbutils.secrets.get(scope="ns-delay", key=...)`, keeping `conf/*.yml` strictly non-secret as required by `docs/ADR/0001-use-pydantic-appconfig.md`.
  - **Fallback for external tooling**: CI/CD deployment credentials live in GitHub Actions Secrets (`#32`), and public dashboard database credentials live in Streamlit Community Cloud Secrets (`#19`, `#29`), keeping Databricks Secrets scoped strictly to Databricks compute.

### Task 4: 100% Free-Tier Verification

- **Verdict**: `Pass`
- **Evidence**:
  - Manually verified by the project owner: the complete platform stack — Databricks Free Edition workspace, serverless compute, Unity Catalog (multiple catalogs, Volumes + Delta tables), Databricks Secrets, Lakebase project creation, GitHub Actions, and NS/KNMI open datasets — runs with **no AWS/Azure/GCP cloud account and no credit card**.
  - Confirmed that Databricks Free Edition is **single workspace, multi-catalog supported**, allowing dedicated catalogs (`CREATE CATALOG IF NOT EXISTS ns_delay_dev` and `ns_delay_prod` in Stage F) using Free Edition default managed storage.
- **Design impact & operational fallbacks**:
  - Confirms the core 100% free-tier project constraint holds end-to-end.
  - Environments use **catalog-level isolation** configured in `conf/<env>.yml`: `ns_delay_dev` for `dev` and `ns_delay_prod` for `prod` (Stage F / `#37`), with clean, identical layer schemas (`bronze`, `silver`, `gold`, `ops`) inherited from `conf/base.yml`.
  - **Fallback**: If any downstream hosting feature is gated on paid tiers (e.g., Databricks Apps or continuous Lakebase sync), host the public dashboard on Streamlit Community Cloud (`#19`) backed by exported Parquet snapshots (`#16`) and/or snapshot-mode Lakebase sync (`#28`).

### Task 5: Lakebase Smoke Test

- **Verdict**: `Pass`
- **Evidence**:
  - Project owner successfully created a **Lakebase project** in Databricks Free Edition (Postgres 18, 1 CU), with auto-suspend enabled by default.
  - Confirmed availability of both **OAuth token** authentication and **native Postgres password roles**.
  - Deep external connection testing (`SELECT 1` from outside the workspace, cold-start latency measurement, and go/no-go validation) remains scheduled for **Block `#26`** as planned.
- **Platform limits recorded**:

| Lakebase Parameter | Observed Free Edition Value |
| :----------------- | :-------------------------- |
| PostgreSQL version | `18` |
| Default compute size | `1 CU` |
| Auto-suspend idle timeout | `5 minutes` |
| Direct connection limit | `218` |
| History retention | `7 days` |
| Authentication modes | OAuth token & native Postgres password roles |

- **Design impact & operational fallbacks**:
  - **Authentication**: External apps (Streamlit dashboard in `#29` and AI Agent in AI stage `#20`) will connect via a **read-only native Postgres password role** (non-expiring credentials suitable for external serverless apps, deep-tested in `#26`). Unidirectional serving remains strict: Delta Gold tables sync one-way to Lakebase, and external apps never write to synced tables.
  - **Cold-start resilience (critical)**: Because compute auto-suspends after **5 minutes of inactivity**, both Block `#29` (dashboard switchover) and AI stage Block `#20` **must** implement:
    1. Exponential-backoff connection retries on wake-up,
    2. Explicit cold-start connection/statement timeouts and user-friendly loading/error messaging,
    3. **Automatic Parquet snapshot fallback** (exported in `#16`) so the public dashboard stays available even if Lakebase is waking up, unavailable, or reaches Free Edition limits.
  - **Connection hygiene**: Keep connection pools small (well below the `218` direct-connection ceiling) and reuse cached clients in Streamlit (`@st.cache_resource`).

---

## 3. Confirmed Platform Coordinates & Configuration Decisions

Block `#2` finalizes the Unity Catalog naming and data source configuration in `conf/base.yml` and `conf/dev.yml`:

| Setting | Confirmed Value (`dev`) | Config Key | Notes |
| :------ | :---------------------- | :--------- | :---- |
| Unity Catalog catalog | `ns_delay_dev` (`prod`: `ns_delay_prod` in Stage F) | `databricks.catalog` | Catalog-level environment isolation (`CREATE CATALOG IF NOT EXISTS ns_delay_dev` using Free Edition default managed storage). |
| Landing Volume schema | `bronze` | `databricks.volume_schema` | Co-located with Bronze layer inside the environment catalog. |
| Landing Volume name | `raw_files` | `databricks.volume_name` | Resolves to `/Volumes/ns_delay_dev/bronze/raw_files` (and `/Volumes/ns_delay_prod/bronze/raw_files` in `prod`). |
| Volume subpaths | `ns_services`, `weather`, `snapshots` | `databricks.volume_paths.*` | Shared defaults in `conf/base.yml`. |
| Layer schemas | `bronze`, `silver`, `gold`, `ops` | `schemas.*` | Clean schemas inherited from `conf/base.yml`; isolated per catalog (`ns_delay_dev.<schema>.*` vs. `ns_delay_prod.<schema>.*`). |
| Secret scope | `ns-delay` | *(Databricks Secrets)* | Not stored in YAML; read via `dbutils.secrets.get(...)`. |
| Primary weather source | `knmi` | `pipeline.weather_source` | Verified directly via `cdn.knmi.nl`; `open_meteo` is fallback. |

---

## 4. Follow-Up Items for Downstream Blocks

- **Block `#3` (DAB v1 & First Job)**: Provision `CREATE CATALOG IF NOT EXISTS ns_delay_dev` (using Free Edition default managed storage), schemas `ns_delay_dev.bronze`, `ns_delay_dev.silver`, `ns_delay_dev.gold`, `ns_delay_dev.ops`, and Volume `ns_delay_dev.bronze.raw_files` (if not yet provisioned), and confirm DAB sync of `src/` + `conf/`. (Provision `ns_delay_prod` analogously in Stage F / `#37`.)
- **Block `#5` (Source Data Profiling)**: Record concrete monthly NS CSV file sizes (compressed `.csv.gz` vs. decompressed `.csv`), row counts, and schema details in `docs/source_data_notes.md`.
- **Block `#6` / `#9` (Ingestion)**: Implement streaming downloads straight into Unity Catalog Volumes without `/tmp` staging; consider keeping raw NS files as `.csv.gz` for Spark reads to save Volume storage.
- **Block `#26` (Lakebase Deep Verification)**: Append external `SELECT 1` results, Provisioned vs. Autoscaling DAB resource syntax, and measured post-5-minute-suspend cold-start latency as an addendum to this document.
- **Repo hygiene (optional before commit)**: Decide whether to keep or remove the temporary exploration notebooks (`notebooks/Train_data_connection_test.ipynb`, `notebooks/Secret_test.ipynb`) once Block `#3` introduces `notebooks/run_config.py`.
