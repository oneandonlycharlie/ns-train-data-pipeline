# `ns_delay` — MVP Source Data Notes (Block `#5`)

> **Status**: Complete (December 2026). Lean MVP reference covering **NS Services**, **`stations-2023-09.csv`**, and **KNMI Hourly Weather** for Blocks `#6`, `#7`, `#9`, and `#10`.

## 1. Sources & Profiling Methodology

| Source | Live URL Pattern | MVP Scope & Volume |
| :----- | :--------------- | :----------------- |
| **NS Services** (CC BY 4.0) | `https://opendata.rijdendetreinen.nl/public/services/services-{YYYY-MM}.csv.gz` | **47 months (`2023-01..2026-11`)**: `~1.5 GiB` `.csv.gz` (`~12.6 GiB` `.csv`, `~88–91M` raw rows; `~56–60M` Silver NS rail rows). `2019–2022` annual-only excluded. |
| **Stations Reference** | `https://opendata.rijdendetreinen.nl/public/stations/stations-2023-09.csv` | `63.5 KiB`, **`591` stations**: `397` Dutch (`NL`) + `194` foreign (`D`, `B`, `F`, `A`, `I`, `CH`, `S`, `DK`, `GB`). `0` nulls / `0` duplicate codes. |
| **KNMI Hourly Weather** | `https://cdn.knmi.nl/knmi/map/page/klimatologie/gegevens/uurgegevens/uurgeg_{STN}_2021-2030.zip` (+ coords from `https://www.daggegevens.knmi.nl/klimatologie/uurgegevens`) | **31 active Dutch land stations** reporting both `FH` + `RH` across `2023-01..2026-11`: `~31 MiB` zipped (`~240 MiB` `.txt`), `0` missing hours (`34,320/34,320` on sampled stations), 100% NL. |

**Profiling Methodology**:
- **Discovery**: Probed live directory indexes via HTTP `GET` and checked candidate URLs via `HEAD` (status, `Content-Length`, `Last-Modified`) without full downloads; selected 3 representative NS months (`2023-01` older winter CET, `2026-10` DST fall-back, `2026-11` latest winter CET).
- **Full-scan streaming**: Downloaded samples to `/tmp` and scanned 100% of all `5,604,122` NS rows + `stations-2023-09.csv` + 4 KNMI zips (`209`, `240`, `260`, `344`) using Python stdlib (`urllib.request`, `gzip`/`zipfile`, `csv.reader`, `ProcessPoolExecutor`) plus Haversine nearest-KNMI validation.
- **Why raw-string streaming over `pandas.read_csv`**: Zero extra dependencies, low RAM without writing uncompressed CSVs to disk, and avoided implicit NA/type coercion that would silently hide Dutch station code `"NA"`, `"0"` delays on cancelled stops, and exact RFC-3339 offset strings.
- **Hygiene**: Deleted all `/tmp` files immediately after profiling (zero raw CSVs or throwaway scripts in git); checks graduate into Block `#6` header validation, `#7`/`#8` unit tests, and `#11` DQ checks.

## 2. NS Services Cross-Month Comparison

| Metric | `2023-01` (Older CET) | `2026-10` (DST Fall-Back) | `2026-11` (Latest CET) | Verdict |
| :----- | --------------------: | ------------------------: | ---------------------: | :------ |
| Size `.csv.gz` / `.csv` (ratio) | `29.76` / `251.06 MiB` (`8.44x`) | `33.38` / `283.06 MiB` (`8.48x`) | `33.09` / `277.09 MiB` (`8.37x`) | Keep `.csv.gz` (~88% savings) |
| Rows (excl. header) / Services | `1,742,944` / `182,633` | `1,951,428` / `213,763` | `1,909,750` / `208,338` | `~1.74–1.95M` stops/month |
| Schema / Malformed / PK dups | `20` cols / `0` / `0` | `20` cols (identical) / `0` / `0` | `20` cols (identical) / `0` / `0` | Zero schema drift; `Stop:RDT-ID` unique |
| Exact `NS` / All-NS (`NS`+`NS Int`+`R-net NS`) | `63.90%` / `65.73%` | `65.70%` / `68.70%` | `65.56%` / `68.56%` | ~31–34% non-NS filtered in Silver |
| Replacement bus/taxi/metro share | `3.11%` (`54,165`) | `4.07%` (`79,333`) | `4.24%` (`81,020`) | Excluded in Silver (NS rail only) |
| Cancelled arrivals (% scheduled) | `5.66%` (`88,289`) | `4.84%` (`84,074`) | `6.46%` (`109,969`) | Cancelled stops store `delay = 0` |
| Arrival delay `p50` / `p95` / `max` (min) | `0` / `4` / `226` | `0` / `5` / `1,453` | `0` / `7` / `311` | `0` neg/decimal; `2026-10` has DB 1440m bug |
| RFC-3339 offsets (`+01:00` / `+02:00` / naive) | `100%` / `0%` / `0` | `23.1%` / `76.9%` / `0` | `100%` / `0%` / `0` | Explicit offsets; `0` naive timestamps |

## 3. MVP Core Schema Contract

- **NS Services (`bronze.services` → `silver.services`)**:
  - **Bronze (`#6`)**: Preserves all 20 raw CSV columns as `STRING` (renamed to Delta-safe `snake_case`, since default Delta mapping rejects `:` and spaces) + `source_file` (`STRING`), `ingest_month` (`STRING`, `YYYY-MM`), `ingested_at` (`TIMESTAMP`).
  - **Silver MVP Core Columns (`#7`/`#8`)**:

| Silver Column | Type | Nullability | Source & MVP Transform |
| :------------ | :--- | :---------- | :--------------------- |
| `stop_rdt_id` | `BIGINT` | `NOT NULL` | `Stop:RDT-ID` — **Primary Key** (`0` nulls / `0` dups in samples). |
| `service_rdt_id` | `BIGINT` | `NOT NULL` | `Service:RDT-ID`. |
| `service_date` | `DATE` | `NOT NULL` | `Service:Date` (`yyyy-MM-dd`; stays 100% inside file month). |
| `service_company_norm` | `STRING` | `NOT NULL` | Normalized `Service:Company` (`ns`→`NS`); filtered to `NS`, `NS Int`, `R-net NS`. |
| `service_type_norm` | `STRING` | `NOT NULL` | Normalized `Service:Type` (`stoptrein`→`Stoptrein`, `i.p.v.`→`ipv`); rail only. |
| `station_code` | `STRING` | `NOT NULL` | `UPPER(TRIM(Stop:Station code))`; `"NA"` preserved via `nullValue=""`. |
| `arrival_time_utc`, `departure_time_utc` | `TIMESTAMP` | `NULLABLE` | RFC-3339 offset strings parsed directly to UTC (`NULL` at origin/destination). |
| `arrival_delay_minutes`, `departure_delay_minutes` | `INT` | `NULLABLE` | Raw integer minutes (`NULL` lockstep with empty timestamp). |
| `is_cancelled` | `BOOLEAN` | `NOT NULL` | Derived from stop/service cancel flags (`#8`); excludes cancelled stops from delay rates. |
| `is_delay_anomaly` | `BOOLEAN` | `NOT NULL` | `delay > 180` or `delay < 0` (flagged in Silver, excluded in Gold). |
| `has_any_scheduled_time` | `BOOLEAN` | `NOT NULL` | `arrival_time_utc IS NOT NULL OR departure_time_utc IS NOT NULL`. |

- **Stations (`stations-2023-09.csv` → `silver.station_weather_map` / `gold.dim_station`)**: `code` (`STRING`, PK), `name_long` (`STRING`), `country` (`STRING`), `geo_lat` (`DOUBLE`), `geo_lng` (`DOUBLE`).
- **KNMI Weather (`bronze.weather_hourly` → `silver.weather_hourly`)**: `STN` → `weather_station_id` (`INT`), `YYYYMMDD`+`HH` → `weather_hour_utc` (`TIMESTAMP`), `FH` → `wind_speed_ms` (`DOUBLE`, `/ 10.0`), `RH` → `precip_mm` (`DOUBLE`, `-1 → 0.0` then `/ 10.0`). Extra fields (`T`, `FX`, `VV`; note `WW` is empty on sampled land stations) deferred to `#44`.

## 4. MVP Pitfalls & Confirmed Decisions

| # | Pitfall & Evidence | Confirmed Handling Decision | Block |
| -: | :----------------- | :-------------------------- | :---- |
| 1 | **Station code `"NA"`** (Nieuw Amsterdam, `2.3k–3.4k`/mo + `stations.csv`) turns to `NULL` under default NA parsers. | Read all CSVs with Spark `option("nullValue", "")` (and `keep_default_na=False` in local tests); assert `"NA"` survives non-null. | `#6`, `#7`, `#10` |
| 2 | **Non-NS operators (`~31–36%`) & replacement buses/metro (`~3–4%`)** plus `2023→2026` label drift (`ns`, `stoptrein`, `i.p.v.`→`ipv`). | **Bronze** stays lossless. **Silver** normalizes casing/spelling, then **filters to NS rail trains only** (`NS`, `NS Int`, `R-net NS`; excludes all non-NS and bus/taxi/metro modes). Reconcile via `bronze_dedup_rows = silver_rows + filtered_non_ns_rows + filtered_ns_replacement_transport_rows`. | `#6`, `#7`, `#12` |
| 3 | **Cancelled stops store `delay = 0`** (`84k–110k`/mo, not `NULL`) and `Service:Maximum delay` is populated only on the origin stop (`0` on ~93% of rows). | Derive `is_cancelled` in Silver and **exclude cancelled stops from `is_delayed`, delay rate, and mean delay** in Gold. Never use `Service:Maximum delay` for stop analytics. | `#7`, `#8`, `#16` |
| 4 | **Extreme delays (`>180m`, `2026-10` DB `1440m` wraparound bug) & `444` no-timestamp rows in `2023-01`**. | DB rows drop via Silver NS filter; keep any surviving NS extreme delays (`is_delay_anomaly`) and no-timestamp rows (`has_any_scheduled_time = false`) in Silver for clean `#12` reconciliation, and **exclude in Gold** (quarantine table deferred to `#46`). | `#7`, `#16`, `#46` |
| 5 | **Overnight spillover (`~1.6k–2.5k` stops/mo in next month) & DST fall-back (`2026-10-25`)** where `02:xx` emits only `+01:00` (`0` rows `+02:00`, causing rare `arrival > departure`). | Partition Bronze by `ingest_month`, Silver by `service_date` (never stop timestamp month); parse RFC-3339 offsets directly to UTC `TIMESTAMP`; fetch KNMI weather ±1 day around train bounds. | `#6`, `#7`, `#9` |
| 6 | **Foreign stations vs. KNMI**: `397/397` `country == "NL"` stations match within `0.43–36.02 km` (`p50 = 15.01 km`), while `75` foreign border stations fall `<= 50 km`; post-2023 codes like `BERHBT` are absent from `stations-2023-09.csv`. | Match KNMI weather **only when `stations.country == "NL"`**; set `weather_station_id = NULL` for `country != "NL"` or unmapped codes; scope weather buckets in Gold to NL stations (or `"unknown"`). | `#10`, `#16` |
| 7 | **KNMI wind-only coastal stations**: `12` coastal/North Sea stations + `209` IJmond have **100% empty `RH`** (note: `209` in `notebooks/data_connection_test.ipynb` is wind-only IJmond; Lelystad Airport is `269`). | Ingest & match **ONLY the 31 active `FH`+`RH` Dutch land stations**: `215, 235, 240, 249, 251, 260, 267, 269, 270, 273, 275, 277, 278, 279, 280, 283, 286, 290, 310, 319, 323, 330, 340, 344, 348, 350, 356, 370, 375, 377, 380`. | `#9`, `#10` |
| 8 | **KNMI `.txt` format, `HH = 1..24` UTC & `RH == -1` sentinel**: lines `1–31` lack leading `#` (header `# STN,YYYYMMDD,...` is line `32`, data line `34`), CRLF + space-padded fields, `RH == -1` (`<0.05 mm`) on `7.5%–9.1%` of hours. | Skip until `# STN,YYYYMMDD`, `TRIM()` every field, compute `weather_hour_utc = to_timestamp(YYYYMMDD) + (HH - 1) hours`, map `RH == -1 → 0.0` before `/ 10.0` scaling. | `#9`, `#10` |

## 5. Volume Layout & Downstream Handoff (`#6`, `#7`, `#9`, `#10`)

```text
/Volumes/<catalog>/bronze/raw_files/       # ns_delay_dev (dev) | ns_delay_prod (prod)
├── ns_services/services-YYYY-MM.csv.gz    # Flat, kept .csv.gz (~1.5 GiB for 47 months)
├── stations/stations-2023-09.csv          # Reference stations snapshot (63.5 KiB)
├── weather/knmi/uurgeg_<STN>_2021-2030.zip # 31 active FH+RH land stations (~31 MiB total)
└── snapshots/delay_rate_by_context.parquet # Gold export for v1.0 & Lakebase fallback (#16/#29)
```

- **Serverless ingestion rules**: No local `/tmp` staging on Databricks Serverless (`docs/feasibility.md`) — stream downloads straight to `<target>.part`, atomically rename on completion, and skip if file exists with matching `Content-Length`. New monthly NS files publish ~4th of the next month.
- **Block `#6` (`bronze.services`)**: Read `.csv.gz` natively with `header=true`, `sep=","`, `encoding="UTF-8"`, `nullValue=""`, explicit 20-column `StringType` schema, and pre-write header check; rename columns to `snake_case`; write idempotently via `replaceWhere` on `ingest_month` across `2023-01..2026-11`.
- **Blocks `#7`/`#8` (`silver.services` + tests)**: Deduplicate on `stop_rdt_id`, apply NS rail filter & log reconciliation counts, parse RFC-3339 to UTC, derive `is_cancelled`/`is_delayed`/`is_delay_anomaly`/`has_any_scheduled_time`; unit-test `"NA"` code, spring/fall DST, cancelled `delay = 0`, `> 3` min boundary, and NS filtering.
- **Blocks `#9`/`#10` (KNMI weather + station map)**: Download 31 `FH`+`RH` decade zips + KNMI coordinates from `daggegevens.knmi.nl`, skip to `# STN,YYYYMMDD`, convert `HH - 1` UTC & `RH == -1 → 0.0`, and Haversine-match `stations.country == "NL"` to nearest active `FH`+`RH` station (`weather_station_id = NULL` for foreign/unmapped).
