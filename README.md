# pit-equity-data-platform

Most backtests are wrong because the data is wrong. This platform is built so
that every number is stored with when it was true and when it was known.

It takes real market, fundamental and macro data (Tiingo, SEC EDGAR, ALFRED),
processes it with Spark into a Delta Lake medallion, models it with dbt on
DuckDB, and serves a research feature table with no look-ahead bias, proven by
tests that fail the build. A small research layer on top measures what getting
this wrong costs.

![Point-in-time vs naive features](docs/img/leakage_demo_fixture.png)

*Fixture data (fictional companies), shown to illustrate the method. Both feature tables come from the same SQL macro; the only difference is when each number counts as known. Real-data results go in [docs/findings.md](docs/findings.md).*

```mermaid
flowchart LR
    S["EDGAR, ALFRED, Tiingo, synthetic ticks"] --> R["raw: immutable files"]
    R -->|"Spark"| B["bronze: Delta"]
    B -->|"Spark"| SV["silver: Delta, point in time"]
    SV -->|"dbt-duckdb"| G["gold: DuckDB, tested"]
    G --> X["research and dashboard"]
```

## The data problems, and where they are solved

| Problem | Approach |
|---|---|
| Look-ahead in fundamentals | `known_date` from EDGAR acceptance times; every restatement kept as a version; ASOF joins on knowledge time |
| Macro revisions | Full ALFRED vintage history as half-open validity windows |
| Corporate actions | My own split and dividend factors, reconciled daily against the vendor's adjusted close |
| Survivorship | 54 delisted names, fetched under their OTC tickers if bankrupt; recycled tickers detected; backtests run with and without them |
| Ticker changes | Stable `security_id` keyed on CIK, ticker history with `valid_from` and `valid_to` |
| Scale | Spark jobs with partitioning, broadcast joins and a measured skew experiment; 10M and 100M synthetic ticks run on a laptop |

The custom dbt test `no_look_ahead` fails the build if any feature used a value
published after its date. A pytest injects a single bad row and checks that the
test catches it.

## Run it

Without API keys, on the fixture dataset (under 2 minutes, Java 17 and
[uv](https://docs.astral.sh/uv/) required):

```bash
make setup
make fixture-e2e     # raw -> bronze -> silver -> dbt build -> research
make test            # unit, Spark and end-to-end tests
make fixture-dashboard
```

With real data: copy `.env.example` to `.env`, add the keys, then

```bash
make ingest-edgar validate-universe ingest-fred
make ingest-tiingo WAIT=1    # free tier: about 10 hours the first time, cached after
make ticks bronze silver dbt-build research
```

`make dagster` opens the same pipeline as a Dagster asset graph.

## Docs

[architecture](docs/architecture.md), [point in time](docs/point-in-time.md)
(a restatement traced end to end), [data model](docs/data-model.md),
[performance](docs/performance.md), [findings](docs/findings.md), and
[decision records](docs/decisions/).

## Stack

Python 3.11+, PySpark 4 and Delta Lake (local mode), dbt-duckdb, Dagster,
pandas, statsmodels, LightGBM, Streamlit. CI runs ruff, sqlfluff, pytest,
`dbt parse` and the full fixture pipeline, with no keys. Tick data is synthetic,
built to match each real daily bar ([ADR 0005](docs/decisions/0005-synthetic-ticks.md)).
