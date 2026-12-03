# Architecture

```mermaid
flowchart LR
    EDGAR["SEC EDGAR: companyfacts.zip, submissions"]
    ALFRED["FRED and ALFRED: 7 series, every vintage"]
    TIINGO["Tiingo: daily prices, supported tickers"]
    GEN["Tick generator: SYNTHETIC trades and quotes"]

    RAW["raw zone: files as downloaded, one folder per run"]
    BRONZE["bronze: Delta, parsed, plus file and batch metadata"]
    SILVER["silver: Delta, cleaned, conformed, point in time"]
    GOLD["gold: DuckDB, dbt models and tests"]
    RESEARCH["research: IC, backtests, ML, leakage demo"]
    DASH["Streamlit dashboard"]
    DAGSTER["Dagster: assets, partitions, checks"]

    EDGAR --> RAW
    ALFRED --> RAW
    TIINGO --> RAW
    TIINGO --> GEN
    GEN --> RAW
    RAW -->|"Spark"| BRONZE
    BRONZE -->|"Spark"| SILVER
    SILVER -->|"dbt-duckdb, delta_scan"| GOLD
    GOLD --> RESEARCH
    GOLD --> DASH
    RESEARCH --> DASH
    DAGSTER -.-> RAW
    DAGSTER -.-> BRONZE
    DAGSTER -.-> SILVER
    DAGSTER -.-> GOLD
    DAGSTER -.-> RESEARCH
```

## Layers

| Layer | Where | Written by | What it holds |
|---|---|---|---|
| raw | `data/raw/{source}/{dataset}/ingested_at=.../` | `ingestion/` | Every file exactly as the source returned it. Never overwritten. |
| bronze | `data/bronze/{table}` (Delta) | `spark_jobs/bronze_*.py` | The same records parsed into columns, with `_file` and `_ingested_at` on every row. Loads skip files already loaded. |
| silver | `data/silver/{table}` (Delta) | `spark_jobs/*.py` | One cleaned, conformed table per concept, keyed on a stable `security_id`. All point-in-time logic lives here. |
| gold | `data/gold/warehouse.duckdb` | `dbt/` | Dimensions, facts, the research feature table, labels, and the data quality models. |
| research | `data/research/` | `research/` | CSVs and charts. |

`PIT_DATA_DIR` moves the whole lake. The fixture run uses `data_fixture/`, so
fixture and real data never mix.

## Why the raw zone is immutable

Each ingestion run writes into a new folder named after its start time, and a
file is first written as `.partial` and renamed when complete. Two things
follow. A crash never leaves a half-written file that looks like a cached
download. And the raw zone is a complete record of what each source said on
each day, which matters for EDGAR and Tiingo: both change history (restated
filings, re-based adjusted prices), and I want to be able to rebuild silver as
of any earlier download.

Silver decides which version wins. For prices and ALFRED, the newest download
wins, because each one is a full history. For EDGAR facts, every snapshot is
merged in and nothing is dropped, because older facts are the restatement
history.

## Where each data problem is solved

| Problem | Where | How |
|---|---|---|
| Look-ahead in fundamentals | `spark_jobs/edgar_fundamentals_pit.py`, `dbt/models/intermediate/int_fundamentals_timeline.sql` | `known_date` from EDGAR's acceptance time; every version kept; ASOF joins on `known_date`. See [point-in-time.md](point-in-time.md). |
| Macro revisions | `spark_jobs/silver_macro.py`, `int_macro_timeline.sql` | Full ALFRED vintage history as half-open validity windows. |
| Corporate actions | `spark_jobs/prices_adjust.py` | My own split and dividend factors, reconciled against Tiingo's adjusted close on daily returns (error) and levels (warning). |
| Survivorship | `config/universe.yml`, `ingestion/tiingo.py`, `dq_survivorship` | 54 delisted names in the universe; bankrupt names fetched under their OTC "Q" tickers; recycled tickers detected and skipped; every backtest run with and without them. |
| Ticker changes | `spark_jobs/silver_reference.py` | `security_id` keyed on CIK; ticker and CIK history with `valid_from` and `valid_to`. |
| Scale and skew | `spark_jobs/ticks_clean.py`, `ticks_to_bars.py` | Partitioned Delta, replaceWhere, broadcast joins, disk-only persistence; time-bucket salting measured against a baseline. See [performance.md](performance.md). |

## Identity

`security_id` is `S` plus the zero-padded CIK, so it survives ticker changes
(FB to META) and ticker reuse (APC went to a different company in 2026).
Successor issuers that changed CIK keep one `security_id` through
`previous_ciks` in the universe config; Alphabet is the real example (Google
Inc. was CIK 1288776 until the 2015 holding-company reorganization). Ticks and
prices are mapped to `security_id` with an as-of join on ticker history, so a
2019 row for `FB` lands on the same security as a 2024 row for `META`.

## Running on a 16 GB laptop

Spark runs in local mode with at most 10 GB of heap (`large` profile) and 4 GB
at `small`. DuckDB reads Delta in place, so nothing is loaded twice. The tick
generator writes one day at a time, so its memory stays flat at any scale
(about 460 MB at `small`). `make fixture-e2e` (tiny ticks) runs in about 75
seconds on a laptop, and about 4 minutes with `small` ticks. Real-data timings
depend mostly on how long the Tiingo free tier takes to download 461 histories
(about 10 hours at 50 requests an hour, once, then cached).
