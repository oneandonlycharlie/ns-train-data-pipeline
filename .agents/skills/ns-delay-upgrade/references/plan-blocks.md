# NS Train Delay DE Project — Detailed Block Reference (#1–#46)

Product: **Will my train get delayed?** (Historical risk query + public dashboard).
Tech stack: Databricks Free Edition, Unity Catalog (Volumes + Delta), Databricks
Asset Bundles (DABs), Lakebase, GitHub Actions. All free tier.

Risk guide:
- **Low**: ~3–4h
- **Medium**: ~4–6h
- **High**: ~6–8h+ (platform unknowns or external dependencies)

---

## Stage A: Architecture (#1–#4)

### #1 Repo Skeleton, Naming Conventions & Config Layer (Risk: Medium)
- **Tasks**: Create repo directories (`src/ns_delay/{config,ingestion,transform,quality,utils,entrypoints}`, `conf/`, `notebooks/`, `resources/`, `tests/`, `docs/`); define naming conventions; create `conf/base.yml` and `conf/dev.yml`; implement config loading & validation; define unified entrypoint signature `run(config) -> RunResult`; set up test fixtures.
- **Deliverables**: Initial commit; `docs/design.md` v1 (module dependency direction, naming conventions, config keys, draft table inventory); `config.py`, YAML configs, `tests/test_config.py`.
- **Acceptance**: `pytest` passes; missing required config fields raise clear validation errors; `docs/design.md` answers "who can import whom, what tables are named, and where config lives."

### #2 Platform & Data Source Feasibility Verification (Risk: High)
- **Tasks**: Test directly on Databricks Free Edition:
  1. Outbound internet access (NS, KNMI, or Open-Meteo).
  2. Upload 1 month of CSV to a Unity Catalog Volume; record size limits.
  3. Create and read a secret.
  4. Confirm the entire chain requires no cloud account or credit card.
  5. Create a Lakebase project as a smoke test to verify form factor and availability (deep external connection testing deferred to `#26`).
- **Deliverables**: `docs/feasibility.md` with per-item verdict (pass / fail / limited), evidence, and design impact.
- **Acceptance**: All 5 items have explicit verdicts; any blocked item documents a fallback.

### #3 Asset Bundle v1, Notebook Launcher & First Job (Risk: High)
- **Tasks**: Create `databricks.yml` (`dev` target, variables) and `resources/jobs.yml` (Job running a notebook task), syncing `src/`; create `notebooks/run_config.py` (parses parameters, adds `sys.path`, calls package entrypoint); implement `utils/logging.py`; entrypoint writes a row to `ops.run_log`.
- **Deliverables**: Bundle config; launcher notebook; `utils/logging.py`; `ops.run_log` table (`run_id`, `job`, `env`, `params`, `status`, `started_at`, `finished_at`).
- **Acceptance**: `databricks bundle validate` passes; after `databricks bundle deploy -t dev`, manual Job trigger succeeds and adds a row to `ops.run_log`; launcher notebook contains zero business logic.

### #4 CI v1 & One-Command Deploy (Risk: Medium)
- **Tasks**: GitHub Actions workflow running lint, `pytest`, and `bundle validate`; local deploy script (e.g., `Makefile` with `make deploy`). Auto-deploy deferred to `#32`.
- **Deliverables**: `.github/workflows/ci.yml`; deploy script; command sequence in `README.md`.
- **Acceptance**: Push triggers all 3 checks green; intentionally broken test turns CI red; one command completes deployment.

---

## Stage B: Core Pipeline (#5–#13)

### #5 Sample Source Data Inspection (Risk: Low)
- **Tasks**: Inspect 2–3 different monthly CSVs using DuckDB or pandas (column names, types, timestamp formats, null encodings, row counts, anomalies); finalize Volume directory & file naming conventions.
- **Deliverables**: `docs/source_data_notes.md` (cross-month diff table, known issues list).
- **Acceptance**: Every sampled month appears in the diff table; every issue has a documented handling decision.

### #6 Bronze & Backfill (Risk: High)
- **Tasks**: `ingestion/bronze_services.py`: read CSV with explicit schema; add `source_file`, `ingest_month`, `ingested_at`; overwrite partition via `replaceWhere` on `ingest_month`; `backfill(months)` iterates over month list, handles schema drift, logs failure and continues if a month fails.
- **Deliverables**: `bronze.services` table; backfill function; tests; 1 row per month in `ops.run_log`.
- **Acceptance**: Running the same month twice yields identical row counts with no duplicates; 3-month backfill succeeds; altering a test file's column name behaves per spec.

### #7 Silver Design & Train Data v1 (Risk: High)
- **Tasks**: Author Silver spec (columns, types, primary key, UTC normalization including DST, cancellation & null rules, dedup key); implement `transform/silver_services.py` (casting, UTC conversion, deduplication); update design doc.
- **Deliverables**: `docs/silver_spec.md`; `silver.services` table; `docs/design.md` v2.
- **Acceptance**: Primary key is unique; 10 sampled rows manually match Bronze; UTC conversion has unit tests on both sides of DST transitions.

### #8 Derived Fields & Unit Tests (Risk: Low)
- **Tasks**: Implement pure functions for arrival/departure delay minutes, `is_cancelled`, `is_delayed` (parameterized threshold, e.g. > 3 min), and station code normalization.
- **Deliverables**: Transform functions; `tests/test_transforms.py` (at least 10 test cases).
- **Acceptance**: `pytest` passes; edge cases covered for negative delays, nulls, and cancellations.

### #9 Weather Ingestion (Risk: High)
- **Tasks**: Select weather source (KNMI or Open-Meteo); download hourly data covering train date range; store in Volume; ingest to Bronze. For v1.0 keep precipitation and wind speed only (full features in `#44`).
- **Deliverables**: `bronze.weather_hourly`; download function; source & terms-of-use notes.
- **Acceptance**: Weather time coverage >= train data range; missing hours inventoried.

### #10 Weather Silver & Station Matching (Risk: High)
- **Tasks**: Build weather Silver (units, UTC, missing-value handling); match train station coordinates to nearest weather station via spherical distance (Haversine).
- **Deliverables**: `silver.weather_hourly`, `silver.station_weather_map`.
- **Acceptance**: Every station has a matched weather station; distance distribution inspected; 5 stations manually spot-checked. *(Checkpoint 1)*

### #11 Data Quality Framework v1 (Risk: Low)
- **Tasks**: `quality/checks.py`: non-null, range, uniqueness, and row-count checks; raise exception on failure; log results to `ops.dq_results`.
- **Deliverables**: DQ framework; wired into Silver task; `ops.dq_results` table.
- **Acceptance**: Injecting a bad row fails the Job and records the failing check name in `ops.dq_results`.

### #12 Full Backfill & Reconciliation (Risk: High)
- **Tasks**: Run Bronze -> Silver across all months; reconcile monthly row counts (CSV == Bronze; Silver == deduplicated Bronze).
- **Deliverables**: `docs/reconciliation.md` with monthly reconciliation table.
- **Acceptance**: Every month has 0 discrepancy or a documented explanation.

### #13 Fix Backfill Issues (Risk: High)
- **Tasks**: Resolve issues uncovered in `#12`; briefly document partitioning choices (full evaluation deferred to `#39`).
- **Deliverables**: Issue list and fix commits.
- **Acceptance**: Full backfill is re-runnable with identical results.

---

## Stage C: Core Gold (#14–#16)

### #14 Gold Model Design & Dimensions (Risk: Medium)
- **Tasks**: Design `gold.fact_stop_event` (grain: one train service stopping once at one station) and dimension tables; design `delay_rate_by_context` grain and bucketing rules; build `gold.dim_station` (with coordinates & nearest weather station), `gold.dim_date`, and time-period flags (peak by minute: morning 06:30–09:00, evening 16:00–18:30).
- **Deliverables**: `docs/gold_model.md`; `gold.dim_station`, `gold.dim_date`.
- **Acceptance**: Every table has documented grain; boundary tests pass for 06:29 / 06:30 / 09:00 / 09:01; dimension primary keys are unique.

### #15 Fact Table (Risk: Medium)
- **Tasks**: Build `gold.fact_stop_event` by joining Silver train stops with Silver hourly weather via nearest weather station + hour, attaching dimension keys.
- **Deliverables**: `gold.fact_stop_event`.
- **Acceptance**: Row count equals Silver train data (no drops or fan-out from join); weather missing rate reported. *(Checkpoint 2)*

### #16 Summary & Statistical Tables (Risk: Medium)
- **Tasks**: Build daily summaries by station, service, and time period; build `gold.delay_rate_by_context` (station × time period × day type × weather bucket -> sample count, delayed count, delay rate, mean delay minutes, Wilson confidence interval) plus medium and coarse granularities for hierarchical fallback; export small Parquet snapshot for v1.0 dashboard.
- **Deliverables**: Summary tables; statistical table; Parquet snapshot; tests.
- **Acceptance**: Summary totals match fact table; sample counts across each granularity sum to fact table; 3 combinations manually verified.

---

## Stage D: v1.0 Release (#17–#25)

### #17 Dashboard v1 (Risk: Medium)
- **Tasks**: Build Streamlit app reading statistical Parquet snapshot for first chart; isolate data access behind `app/data_access.py` with config-driven source selection.
- **Deliverables**: `app/dashboard/`, `app/data_access.py`, Chart 1.
- **Acceptance**: Runs locally and renders Chart 1; switching config swaps backend (snapshot, Lakebase, or another Postgres).

### #18 Dashboard Charts 2–3 (Risk: Medium)
- **Tasks**: Add time-period × day-of-week heatmap, station ranking, and weather-vs-delay chart.
- **Deliverables**: 3 charts, each with a 1-sentence caption and metric definition including sample size.
- **Acceptance**: Every displayed number traces back to the Gold statistical tables.

### #19 Public Deployment (Risk: High)
- **Tasks**: Deploy to external public host (e.g., Streamlit Community Cloud; evaluate Databricks Apps later); configure secrets securely; measure cold-start latency.
- **Deliverables**: Public URL.
- **Acceptance**: Accessible without login; zero secrets in git history.

### #20 README & v1.0 Release (Risk: Low)
- **Tasks**: Write `README.md` (overview, architecture diagram, deploy & backfill guide, known limitations, roadmap); tag `v1.0`; write Release notes.
- **Deliverables**: `README.md`, architecture diagram, `v1.0` tag, Release notes.
- **Acceptance**: A newcomer can understand the repo in ~30 minutes; roadmap lists incremental ingestion, DQ v2, Lakebase serving, etc.

### #21–#25 Pre-Release Overflow Buffers (×5)
- **Purpose**: Absorb overruns from `#1`–`#20`. If unused, start `#26` early. *(Checkpoint 3: v1.0 Release)*

---

## Stage E: Lakebase Serving Layer (#26–#29)

### #26 Lakebase External Connection Deep Verification (Risk: High)
- **Tasks**: Determine Provisioned vs Autoscaling mode; create read-only role (try native Postgres password role first); connect from outside workspace; record post-sleep cold-start latency and quota limits. Timebox strictly to 4h; if blocked, mark pending/fallback.
- **Deliverables**: `docs/feasibility.md` addendum; go/no-go decision on Lakebase.
- **Acceptance**: Recorded external `SELECT 1` success, or documented "blocked" decision with snapshot fallback.

### #27 Lakebase Bundle Declaration (Risk: High)
- **Tasks**: Declare Lakebase project/database in DAB (matching `#26` mode); enable Change Data Feed (CDF) on Gold statistical tables.
- **Deliverables**: Bundle resource definitions; `ALTER TABLE ... SET TBLPROPERTIES (delta.enableChangeDataFeed = true)`.
- **Acceptance**: `bundle deploy` creates Lakebase resource; `DESCRIBE DETAIL` confirms CDF enabled.

### #28 Synced Tables & External Query (Risk: High)
- **Tasks**: Create synced tables (Delta -> Lakebase) in bundle; query externally with read-only role; measure sync latency.
- **Deliverables**: Synced table definitions in bundle; connection docs (no passwords).
- **Acceptance**: External row count matches Delta; updating Delta propagates to Lakebase with latency recorded.

### #29 Dashboard Switchover to Lakebase (Risk: Medium)
- **Tasks**: Switch data access layer to Lakebase; handle cold start & connection retries; keep Parquet snapshot as automatic fallback.
- **Deliverables**: Switchover commit; resilience logic; updated `README.md`.
- **Acceptance**: Dashboard numbers match snapshot version; first request after DB sleep succeeds or shows a friendly message. *(Checkpoint 4)*

---

## Stage F: Reliability & Incremental (#30–#37)

Ordered by priority (trim from back if behind).

### #30 Gold DQ & Automatic Reconciliation (Risk: Medium)
- **Tasks**: Add Gold checks (fact rows == Silver rows, summary totals == fact, rates in `[0, 1]`, counts >= 0); automate monthly reconciliation inside the Job.
- **Deliverables**: Gold DQ rules; Gold rows in `ops.dq_results`.
- **Acceptance**: Mutating a Gold number causes Job failure naming the violated check.

### #31 Full Run Log & Failure Alerts (Risk: Medium)
- **Tasks**: Complete `ops.run_log` (row counts, duration, status, error message); configure email notification on Job failure.
- **Deliverables**: Complete `ops.run_log`; "last 7 days runs" query.
- **Acceptance**: Induced Job failure sends notification and records error in `ops.run_log`.

### #32 CI Auto-Deploy (Risk: High)
- **Tasks**: Configure Databricks auth via GitHub Secrets; auto-run `bundle deploy -t dev` and trigger Job on merge to `main`.
- **Deliverables**: `.github/workflows/deploy.yml`; auth setup guide (no secrets).
- **Acceptance**: Pushing to `main` automatically updates workspace code/Job and triggers a passing run.

### #33 Incremental Design (Risk: Low)
- **Tasks**: Design `ops.ingest_ledger` (`file_name`, `checksum`, `row_count`, `status`, `processed_at`); define new-file vs modified-file semantics.
- **Deliverables**: Ledger table; design notes.
- **Acceptance**: Resubmitting identical file is skipped as processed; modified content is detected as revision.

### #34 Silver MERGE Writes (Risk: Medium)
- **Tasks**: Switch Silver writes from overwrite to primary-key `MERGE`; support reprocessing revised months.
- **Deliverables**: MERGE logic; tests.
- **Acceptance**: Running same month twice keeps row count constant; editing 1 row in source updates only that row.

### #35 Incremental End-to-End Test (Risk: Low)
- **Tasks**: Simulate adding 1 new month: drop new file, process only that file, update Silver and Gold.
- **Deliverables**: Integration test script/notebook; runbook.
- **Acceptance**: `ops.ingest_ledger` and `ops.run_log` prove only the new month ran, significantly faster than full backfill. *(Checkpoint 5)*

### #36 Data Quality v2: Config-Driven Rules (Risk: Medium)
- **Tasks**: Declare tables & rules in `conf/dq_rules.yml`; extend `ops.dq_results` with rule, threshold, actual value, severity (`warn` / `fail`).
- **Deliverables**: `conf/dq_rules.yml`; rule runner.
- **Acceptance**: Adding a new rule requires editing YAML only (no Python changes).

### #37 Multi-Task Bundle Pipeline (Risk: High)
- **Tasks**: Upgrade Job to multi-task DAG (`ingest -> silver -> dq -> gold` with dependencies); configure `dev` and `prod` targets (simulate `prod` via namespace if Free Edition restricts workspaces); add retries, timeouts, schedule (paused in `dev`).
- **Deliverables**: Upgraded `resources/jobs.yml` and `databricks.yml`.
- **Acceptance**: `bundle deploy` succeeds on both targets; forcing Task 2 to fail skips downstream tasks.

---

## Stage G: Tests, Docs & Wrap-up (#38–#43)

### #38 Test Completion & CI Integration Tests (Risk: High)
- **Tasks**: Complete unit tests for transforms, config, DQ rules; add small-sample E2E integration test in CI; configure `.pre-commit-config.yaml`.
- **Deliverables**: Expanded tests + coverage report; integration test; `.pre-commit-config.yaml`.
- **Acceptance**: Core module coverage reaches agreed target (e.g., 80%); PR triggers passing integration tests.

### #39 Gold Metadata & Performance (Risk: Low)
- **Tasks**: Add Unity Catalog table/column comments and PK/FK constraints; benchmark partitioning vs Liquid Clustering on `gold.fact_stop_event` across 2 benchmark queries.
- **Deliverables**: Annotated Gold tables; `docs/performance.md`.
- **Acceptance**: Every Gold table & key column documented in Catalog Explorer; before/after query timings recorded.

### #40 Data Dictionary (Risk: Low)
- **Tasks**: Document every Silver and Gold column (description, type, unit, source, example).
- **Deliverables**: `docs/data_dictionary.md` (manual or generated from UC comments).
- **Acceptance**: Every column documented and consistent with Unity Catalog comments.

### #41 Decision Records & Final Architecture Diagram (Risk: Low)
- **Tasks**: Write 5–8 ADRs (layering, idempotency, timezone/DST handling, Lakebase serving layer, why no custom ML model here, etc.); draw final architecture diagram.
- **Deliverables**: `docs/decisions.md`, `docs/architecture.*`.
- **Acceptance**: Each ADR covers context, options, decision, and tradeoffs; diagram matches deployed resources.

### #42 Cold-Start Drill & Wrap-up (Risk: Low)
- **Tasks**: Fresh clone, deploy and run E2E using `README.md` only; fix any doc/script gaps; tag release (e.g. `v1.2`); write `docs/roadmap.md`.
- **Deliverables**: `v1.2` tag; drill log; `docs/roadmap.md`.
- **Acceptance**: Completed solely via `README.md`; all 7 DE Definition of Done items checked off.

### #43 Core Buffer (×1)
- **Purpose**: Absorb overruns from `#26`–`#42`; if unused, start Stage H early.

---

## Stage H: Optional Enhancements (#44–#46)

Only execute if core blocks leave time; otherwise document in `docs/roadmap.md`.

### #44 Full Weather Features (Risk: Medium)
- **Tasks**: Add temperature, visibility, snow, and icing flags; review station-to-weather-station matches.
- **Deliverables**: Extended weather features and match audit.
- **Acceptance**: Missing rates quantified; spot-check passes.

### #45 Rerun & Reconciliation (Risk: Medium)
- **Tasks**: Rerun Gold & statistical tables with full weather; update reconciliation, Gold DQ, Lakebase sync, and dashboard.
- **Deliverables**: Updated statistical tables and reconciliation notes.
- **Acceptance**: Reconciliation passes; dashboard matches updated tables.

### #46 Quarantine Tables & Severity Tiers (Risk: Low)
- **Tasks**: Route violating rows to `quarantine.<table>` with failure reason; enforce `warn` vs `fail` severities.
- **Deliverables**: Quarantine tables, routing logic, tests.
- **Acceptance**: Bad data injection fails Job on `fail` rules, logs only on `warn` rules, and writes offending rows with reasons to quarantine.

---

## Lakebase & Asset Bundles Technical Notes

- DABs ("Declarative Automation Bundles") start at `#3` and upgrade to a multi-task DAG at `#37`.
- Lakebase has two modes: **Provisioned** (database instance resources) and **Autoscaling** (`postgres` project, branch, synced table resources) — confirm exact mode in `#26`.
- Synced tables require Unity Catalog Delta sources; `continuous` mode requires Change Data Feed (`snapshot` mode can be used first).
- External auth supports OAuth tokens (~1h expiry, requires rotation) and native Postgres password roles (non-expiring; recommended read-only for dashboard app first).
- Data flow is strictly one-way (Delta -> Postgres). App-owned data belongs in a separate schema in the same Lakebase instance.

## Reference Links

- Databricks Free Edition + Lakebase: https://databricks.com/blog/whats-coming-next-free-edition
- Lakebase overview: https://learn.microsoft.com/azure/databricks/oltp/about
- Lakebase + DABs typical project: https://learn.microsoft.com/en-in/azure/Databricks/oltp/projects/dabs-typical-project
- Lakebase release notes: https://docs.databricks.com/aws/en/release-notes/lakebase/
- Lakebase auth (OAuth & native Postgres): https://docs.databricks.com/aws/en/oltp/oauth
- External app connection: https://learn.microsoft.com/azure/databricks/oltp/projects/external-apps-connect
- Wilson CI paper: Brown, Cai, DasGupta, *Interval estimation for a binomial proportion*, Statistical Science (2001).
