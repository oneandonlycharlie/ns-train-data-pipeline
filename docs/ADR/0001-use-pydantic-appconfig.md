# ADR-0001: Use a Strict Pydantic `AppConfig` for Layered Configuration

- **Status**: Accepted
- **Date**: 2026-12-21
- **Block**: `#1` (Repo Skeleton, Naming Conventions & Config Layer)
- **Related**:
  - `docs/design.md`
  - `src/ns_delay/config/config.py`
  - `conf/base.yml`, `conf/dev.yml`
  - `tests/test_config.py`

## Context

The `ns_delay` pipeline runs across multiple execution contexts: local unit tests (without a Databricks cluster), `dev`, and `prod` on Databricks Free Edition. Databricks Free Edition provides a single workspace with multi-catalog support (verified in Block `#2`), so environment isolation uses dedicated catalogs (`ns_delay_dev` for `dev`, `ns_delay_prod` for `prod`) with clean layer schemas (`bronze`, `silver`, `gold`, `ops`).

Every pipeline task also needs consistent access to:
- Unity Catalog coordinates (`catalog`, layer `schemas`, logical `tables`, and landing `Volumes` paths)
- Domain parameters (`timezone`, `delay_threshold_minutes`, morning/evening peak windows, `weather_source`, `wilson_confidence_level`)
- Operational settings (`env`, logging level and format)

Hardcoding table names, paths, or parameters inside Python modules or notebooks creates environment-leakage risk (e.g., a dev run writing to prod tables), duplicates string formatting across modules, and makes configuration errors surface late—after spinning up Databricks compute.

## Options Considered

1. **Hardcoded constants or flat environment variables**
   - *Pros*: Minimal boilerplate at project start.
   - *Cons*: Poorly suited to nested configuration (table registries, time windows, Volume subpaths); scatters configuration across code; easy to accidentally mix dev and prod targets.
2. **Plain `dict` loaded directly via `yaml.safe_load()`**
   - *Pros*: Externalizes configuration from code with zero schema boilerplate.
   - *Cons*: No static typing or IDE autocomplete; misspelled keys or invalid values fail silently or deep inside a pipeline run; mutable dicts can be altered accidentally mid-run; callers must manually concatenate `<catalog>.<schema>.<table>` and Volume paths everywhere.
3. **Typed, immutable Pydantic `AppConfig` with layered YAML loading**
   - *Pros*: Fail-fast validation at startup with clear field-level errors; strong typing and IDE support; immutability; centralized FQN/Volume path resolution; clean dependency injection (`run(config: AppConfig) -> RunResult`) for local unit testing and environment switching.
   - *Cons*: Requires maintaining Pydantic schema models alongside YAML files and adds `pydantic` + `pyyaml` as package dependencies.

## Decision

We adopt **Option 3**: represent all non-secret runtime configuration as a strict, immutable Pydantic model (`AppConfig`) loaded via `load_config(env=..., config_dir=..., overrides=...)`.

Key design rules:
1. **Three-layer precedence**:
   - `conf/base.yml` holds cross-environment defaults and intentionally omits environment-specific required fields (`env`, `databricks.catalog`, `volume_schema`, `volume_name`) so running without an explicit environment fails fast.
   - `conf/<env>.yml` (e.g., `conf/dev.yml`) supplies environment-specific Unity Catalog coordinates (`databricks.catalog`, `volume_schema`, `volume_name`) and overrides, inheriting clean layer schemas (`bronze`, `silver`, `gold`, `ops`) from `conf/base.yml`.
   - Optional runtime `overrides` allow Databricks Job parameters or tests to override individual keys without mutating YAML files.
2. **Strict validation and immutability**:
   - All config models inherit from `_StrictModel` with `ConfigDict(extra="forbid", frozen=True)`. Unknown or misspelled YAML keys raise `ConfigValidationError` immediately, and loaded configs cannot be mutated at runtime.
   - Domain validators enforce `snake_case` Unity Catalog identifiers, valid IANA timezones, ordered `HH:MM` peak windows, and valid numeric bounds (`delay_threshold_minutes >= 0`, `0 < wilson_confidence_level < 1`).
3. **Centralized identifier & path helpers**:
   - Callers resolve 3-part Delta table names via `config.table_fqn("<key>")` or `config.fqn("<layer>", "<table>")` and Volume paths via `config.databricks.resolve_volume_path(...)`, eliminating ad-hoc string concatenation.
4. **Uniform injection & strict module boundary**:
   - Every pipeline entrypoint receives `config: AppConfig` (`run(config: AppConfig) -> RunResult`), aligning with the Twelve-Factor App configuration principle.
   - `ns_delay.config` may only import stdlib, `pydantic`, and `pyyaml` (no sibling `ns_delay` packages), enforced automatically by `TestModuleDependencyDirection`.
5. **Secrets excluded**:
   - Credentials and API keys must never be stored in `conf/*.yml` or `AppConfig` YAML sources; they are managed via Databricks Secrets or GitHub Actions Secrets.

## Consequences & Tradeoffs

### Positive
- **Fail-fast safety**: YAML typos, missing environment files, or out-of-range business parameters fail locally in milliseconds before touching cloud compute or Delta tables.
- **Zero-code environment switching**: Switching between `dev`, `prod`, and `test` requires only changing the environment overlay (`load_config(env=...)`), preventing accidental cross-environment writes.
- **Easy refactoring after Block `#2`**: Provisional Unity Catalog catalog/schema/Volume names can be finalized in `conf/<env>.yml` (e.g., adopting catalog-level isolation with `ns_delay_dev` / `ns_delay_prod` and clean schemas) without touching any pipeline code.
- **High testability**: Unit tests can construct or override `AppConfig` cleanly without filesystem or Databricks side effects.

### Tradeoffs
- **Schema maintenance overhead**: Adding a new configuration key requires updating both `src/ns_delay/config/config.py` and `conf/*.yml`. This friction is intentional—it keeps configuration documented, typed, and typo-resistant.
- **Additional dependencies**: `pydantic` and `pyyaml` are core runtime dependencies of `ns_delay`.
- **Separate secrets path**: Secrets must be injected via secret scopes/environment mechanisms outside the YAML config layer.

## Verification

All invariants above are enforced automatically in `tests/test_config.py`, including:
- Layer merging precedence and `NS_DELAY_ENV` / `NS_DELAY_CONFIG_DIR` discovery
- Strict rejection of unknown keys, missing required fields, and invalid domain values
- Immutability (`frozen=True`)
- `table_fqn()`, `fqn()`, and `resolve_volume_path()` resolution
- AST-based verification that `ns_delay.config` has no forbidden internal imports
