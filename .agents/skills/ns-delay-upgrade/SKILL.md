---
name: ns-delay-upgrade
description: >-
  Guides building and upgrading the "Will my train get delayed?" NS Train data
  engineering pipeline in Databricks Free Edition according to the 46-block
  project plan (Stages A–H). Use when planning, implementing, reviewing, or
  verifying any block (#1–#46) of the ns_delay repo upgrade, Asset Bundles,
  Bronze/Silver/Gold Delta tables, data quality checks, Streamlit dashboard,
  or Lakebase serving layer.
---

# NS Train Delay Data Pipeline — Upgrade & Build Skill

This skill encodes the technical architecture, execution rules, and 46-block
implementation plan for the **Will my train get delayed?** Data Engineering (DE)
project (`ns_delay`).

> For detailed task, deliverable, and acceptance specs for every block (#1–#46),
> read [references/plan-blocks.md](./references/plan-blocks.md).

## Hard Rules (Owner Policy)

- **No `git commit` or `git push`**: Agents may only generate/edit code, docs,
  and tests — **NEVER run `git commit` or `git push`** (all commits and pushes
  are performed exclusively by the owner; leave changes uncommitted in the
  working tree).
- **Concise & Minimal (MVP-first)**: Keep all documentation and code as concise
  and minimal as possible — avoid bloated prose, unused columns/config,
  speculative abstractions, or premature edge-case boilerplate.

## Core Technical Constraints

- **100% Free Tier**: Databricks Free Edition (including Lakebase), Unity
  Catalog (Volumes + Delta tables), Databricks Asset Bundles (DABs), GitHub
  Actions, and free NS / KNMI (or Open-Meteo) data. Do **not** introduce paid
  cloud services (no Azure/AWS/GCP accounts or credit-card-gated resources).
- **Package-First Code Architecture**: All business logic lives in the Python
  package `src/ns_delay/`. Databricks Asset Bundles sync `src/` to the
  workspace; Databricks Jobs execute a thin launcher notebook
  (`notebooks/run_config.py`) that only parses parameters, updates `sys.path`,
  and invokes a package entrypoint. **Never put business logic in notebooks.**
- **Uniform Entrypoint Contract**: Every pipeline entrypoint implements
  `run(config: AppConfig) -> RunResult`.
- **Naming Flexibility**: Default logical schema prefixes are `bronze`,
  `silver`, `gold`, and `ops` (and `quarantine` in #46). Exact Unity Catalog
  catalog/schema/volume names are driven by YAML config (`conf/base.yml` +
  env override like `conf/dev.yml`) and finalized after Block #2 platform
  verification.
- **Unidirectional Serving**: Gold statistical tables sync one-way from Unity
  Catalog Delta tables to Lakebase (Postgres). Downstream apps (dashboard and
  future AI agent) connect via a read-only role and never write to synced Gold
  tables; app-owned tables live in a separate Lakebase schema.

## Module Dependency Direction

Maintain strict one-way imports inside `src/ns_delay/`:

```text
entrypoints -> {config, ingestion, transform, quality, utils}
ingestion   -> {config, utils}
transform   -> {config, utils}
quality     -> {config, utils}
config      -> (stdlib / pydantic / pyyaml only)
utils       -> (stdlib / logging / pure helpers only)
```

Never let `config` or `utils` import from `ingestion`, `transform`, `quality`,
or `entrypoints`, and never import `entrypoints` from lower layers.

## Stage Roadmap

| Stage | Blocks | Goal |
| :---- | :----- | :--- |
| **A: Architecture** | `#1`–`#4` | Repo skeleton, naming, config layer, platform feasibility, DAB v1 + first Job, CI v1 |
| **B: Core Pipeline** | `#5`–`#13` | Source data profiling, Bronze + backfill, Silver trains & weather, station matching, DQ v1, full reconciliation |
| **C: Core Gold** | `#14`–`#16` | `dim_station`, `dim_date`, `fact_stop_event`, daily summaries, `delay_rate_by_context` (Wilson CI + fallback granularities) + Parquet snapshot |
| **D: v1.0 Release** | `#17`–`#20` (+`#21`–`#25` buffer) | Streamlit dashboard (snapshot-backed, swappable data access), public deployment, README, `v1.0` tag |
| **E: Lakebase Serving** | `#26`–`#29` | External connection verification, DAB Lakebase declaration + CDF, synced tables, dashboard switchover with snapshot fallback |
| **F: Reliability & Incremental** | `#30`–`#37` | Gold DQ + auto-reconciliation, `ops.run_log` + failure alerts, CI auto-deploy, `ops.ingest_ledger`, Silver MERGE, incremental E2E, YAML DQ v2, multi-task DAB |
| **G: Tests, Docs & Wrap-up** | `#38`–`#43` | Coverage + CI integration tests, UC metadata & clustering benchmark, data dictionary, decision records & architecture diagram, cold-start drill (`v1.2`) |
| **H: Enhancements (Optional)** | `#44`–`#46` | Full weather features (temp/visibility/snow/ice), rerun + reconciliation, quarantine tables + warn/fail tiers |

## Block Execution Protocol

Follow this workflow whenever working on a block:

1. **Load the block spec**: Read the target block (`#N`) from
   [references/plan-blocks.md](./references/plan-blocks.md), noting its
   **Risk**, **Tasks**, **Deliverables**, and **Acceptance Criteria**.
2. **Check prerequisites & existing code**: Inspect `docs/design.md`,
   `docs/feasibility.md` (once created in `#2`), and prior block outputs before
   writing code.
3. **Implement cleanly**:
   - Keep configuration in `conf/*.yml` (never hardcode catalog/schema/paths or
     secrets in Python code).
   - Write pure, unit-testable functions for transforms and quality logic.
   - Never put secrets or credentials into repository files, and **never run
     `git commit` or `git push`** (leave changes in the working tree for the
     owner).
4. **Verify acceptance criteria**: Every block is only complete when every
   acceptance check passes (e.g., `pytest`, `ruff check`, `databricks bundle validate`,
   manual/automated verification queries).
5. **Handle unfinished work & scope pressure**:
   - Carry unfinished items into the top of the next block; flag stop-loss if a
     block grows beyond ~6 hours so the user can decide whether to continue,
     split, or trim.
   - **Pre-v1.0 levers** (protect v1.0 release): simplify weather to
     precipitation + wind + nearest station; start dashboard with 2 charts;
     defer context delay-rate table if needed and start with daily descriptive
     charts; consume `#21`–`#25` buffers first.
   - **Post-v1.0 cut order** (if behind): `#39` -> `#37` -> `#36` -> `#32` ->
     shorten `#40`/`#41` -> `#44`–`#46`.
   - **Never cut**: `#30`–`#31` (reliability), `#33`–`#35` (incremental), `#38`
     (tests), `#42` (cold-start drill).

## DE Definition of Done

Before declaring the DE project complete, verify all 7 core criteria:

1. Any month can be backfilled with one command; reruns are idempotent (`#6`, `#12`, `#34`).
2. Adding a new month processes only incremental data (`#33`–`#35`).
3. Data quality checks cover core tables and fail the Job on violations (`#11`, `#30`, `#36`).
4. `ops.run_log` answers how many rows the last run processed and whether it failed (`#31`).
5. Transform functions have unit tests run automatically in CI (`#8`, `#38`).
6. `README.md` includes architecture diagram, data dictionary, and design tradeoffs (`#20`, `#40`, `#41`).
7. Statistical tables sync to Lakebase and the dashboard is publicly accessible (`#17`–`#19`, `#27`–`#29`).
