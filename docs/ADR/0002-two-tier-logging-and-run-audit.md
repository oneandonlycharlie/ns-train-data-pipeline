# ADR-0002: Two-Tier Logging, Run Audit Table (`ops.run_log`), and Fail-Loud Error Propagation

- **Status**: Accepted
- **Date**: 2026-12-21
- **Blocks**: `#1` (`RunResult` contract), `#3` (thin launcher & logging init), `#31` (`ops.run_log` & alerting), `#37` (multi-task DAG & Repair Runs)
- **Related**:
  - `docs/design.md`
  - `docs/ADR/0001-use-pydantic-appconfig.md`
  - `src/ns_delay/entrypoints/base.py`
  - `src/ns_delay/utils/logging.py` *(planned in `#3`)*
  - `notebooks/run_config.py` *(planned in `#3`)*

## Context

Under the Package-First architecture, all pipeline business logic lives inside `src/ns_delay/` and Databricks Jobs invoke a single thin launcher notebook (`notebooks/run_config.py`). When tasks run—or fail—in production or development, operators need two distinct kinds of observability:

1. **Real-time execution visibility & debugging**: watching live step progress while a task is `Running`, viewing Spark stage progress, and reading full Python tracebacks immediately when a task fails.
2. **Durable, queryable run history & business metrics**: answering operational questions across runs via SQL (e.g., *did the last run fail, how many rows were processed, is runtime drifting, or did row counts drop unexpectedly?*). Databricks Job UI history expires after ~60 days, Databricks Free Edition has limited access to enterprise `system.*` tables, and platform metadata does not capture domain metrics such as `rows_processed`.

At the same time, dumping verbose line-by-line application logs into a Delta table creates unnecessary storage and small-file maintenance overhead. Furthermore, if the thin launcher catches exceptions to record failures without re-raising them, Databricks will mistakenly mark failed tasks as `SUCCESS`, breaking downstream blocking, alerts, and Repair Runs.

## Options Considered

1. **Databricks UI & Driver Logs only (no `ops.run_log` table)**
   - *Pros*: Zero extra Delta tables to maintain; pragmatic for small pipelines where engineers only inspect recent failures manually in the UI.
   - *Cons*: Run history expires (~60 days); no SQL-queryable audit trail across tasks; cannot track business-level metrics (`rows_processed`, custom DQ metrics) or build longitudinal SLA/volume checks.
2. **Persist all line-by-line application logs into a Delta table**
   - *Pros*: Every log line is stored and queryable in SQL.
   - *Cons*: High write volume (thousands of rows per run), severe small-file proliferation, bloated storage, and worse live-debugging UX than Databricks' native Notebook output.
3. **Two-tier logging & run audit (Native live stdout logs + 1-row-per-run `ops.run_log` + strict re-raise)**
   - *Pros*: Real-time log streaming in Databricks UI with zero custom log infrastructure; tiny, SQL-queryable Delta audit table; full native support for Databricks failure alerts and Repair Runs.
   - *Cons*: Requires maintaining one lightweight Delta table (`ops.run_log`) and enforcing small-file compaction / error message truncation.

## Decision

We adopt **Option 3**: separate **ephemeral live execution logs** from **durable run-level audit summaries**, and enforce **fail-loud error propagation** in the thin launcher.

### 1. Tier 1 — Live Execution & Debug Logs (Databricks Native)
- All step-level progress logs and full stack traces use Python's standard `logging` module, configured once at startup via `src/ns_delay/utils/logging.py` using `config.logging.level` (`DEBUG` in `dev`, `INFO` in `prod`) and optional structured JSON formatting (`config.logging.json_format`).
- The root handler streams to `sys.stdout` and flushes on emit so logs appear in the Databricks Notebook task output in real time (avoiding Python's default `WARNING` level and stdout buffering delays), alongside native Spark job progress bars and Driver logs (`stdout`/`stderr`/`log4j`).
- Line-by-line logs are **never** persisted to Delta tables; their retention is managed automatically by Databricks.

### 2. Tier 2 — Run-Level Audit Table (`ops.run_log`)
- Every entrypoint implements `run(config: AppConfig) -> RunResult` (`src/ns_delay/entrypoints/base.py`), writing **exactly one summary row per task execution** to `ops.run_log`: `run_id`, `job`, `env`, `status` (`success` / `failed` / `skipped`), `started_at`, `finished_at`, `params`, `rows_processed`, `metrics`, and `error_message`.
- Because volume is strictly 1 row per task run (~3,650 rows/year, <1 MB for 10 daily tasks), table growth is negligible.
- Guardrails to keep `ops.run_log` low-maintenance at scale:
  - **Truncate `error_message`** (e.g., max 2,000 characters) to store concise failure summaries; full tracebacks are inspected in Databricks UI via `run_id`.
  - **Mitigate small files** caused by single-row appends by enabling Delta auto-compaction (`delta.autoOptimize.autoCompact = true`) and/or running periodic `OPTIMIZE`.
  - **Apply optional retention (TTL)** if run frequency grows (e.g., periodic `DELETE` + `VACUUM` for records older than 180–365 days).

### 3. Fail-Loud Error Propagation & Repair Run Support
- `notebooks/run_config.py` wraps entrypoint execution so that:
  1. Unhandled exceptions are logged with `logger.exception(...)`, written to `ops.run_log` as `RunStatus.FAILED` inside a guarded helper (so audit-logging errors never mask the original exception), and **always re-raised**.
  2. Explicit failure returns (`result.status == RunStatus.FAILED`, such as data quality gate violations) are persisted to `ops.run_log` and then **raised as an exception**.
- Re-raising ensures Databricks natively:
  - Marks the task `FAILED` in the Workflows UI (with stack traces pointing directly to `src/ns_delay/...` source lines);
  - Blocks downstream dependent tasks from running on corrupt or incomplete data;
  - Triggers configured Job failure notifications (`#31`);
  - Supports **Databricks Repair Runs**: after fixing code (`databricks bundle deploy`) or adjusting parameters, clicking *Repair run* skips succeeded upstream tasks and re-executes only failed tasks and their downstream dependents. (Safe re-execution is guaranteed by pipeline idempotency in `#6`, `#33`, and `#34`.)

## Consequences & Tradeoffs

### Positive
- **Zero-compromise live debugging**: Real-time log streaming, Spark progress bars, Driver logs, and pinpoint Python package tracebacks work directly in Databricks UI.
- **Tiny, high-value audit trail**: One SQL query against `ops.run_log` answers recent failures, row-count anomalies, and duration trends well beyond Databricks' UI retention window.
- **Native Workflows integration**: Downstream blocking, failure alerting, and Repair Runs work out of the box without custom orchestrator logic.
- **Single implementation point**: Logging setup, `ops.run_log` persistence, and re-raise semantics are implemented once in `notebooks/run_config.py` instead of duplicated across a dozen task notebooks.

### Tradeoffs
- **Extra operational table**: Adds `ops.run_log` to the Unity Catalog `ops` schema, requiring auto-compaction / periodic `OPTIMIZE` to prevent small-file buildup from single-row appends.
- **Launcher indirection**: Engineers inspect `job` parameters to see which entrypoint ran rather than opening a task-specific notebook file, which is slightly less direct for very small pipelines (~10 static jobs) compared to one thin notebook per task.

## Verification

- `RunResult` schema invariants (mandatory `error_message` when `status == "failed"`, `finished_at >= started_at`) are unit-tested in `tests/test_config.py`.
- End-to-end verification in Blocks `#3` and `#31` will confirm:
  1. Live `logger.info` output streams into Databricks Notebook task output while running.
  2. An intentional task failure records a `failed` row in `ops.run_log`, marks the Databricks task `FAILED`, blocks downstream tasks, and recovers cleanly via a Databricks **Repair run**.
