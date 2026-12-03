# 0004: Dagster, with every table as an asset

Status: accepted

## Context

The pipeline has about 60 tables across five layers, three external sources
with different refresh cadences, one daily-partitioned chain (synthetic ticks),
and a dbt project. I want to see lineage from a raw file to a research result,
rerun one day of ticks without touching anything else, and see dbt test
results next to the tables they test.

## Decision

Dagster, defined in `orchestration/definitions.py`:

- Every ingestion step, Spark job and research module is an asset. A Spark job
  that writes several Delta tables is one multi-asset, so its tables show up
  separately in lineage but run as one step.
- dbt models are loaded from the dbt manifest with `dagster-dbt`. The dbt
  sources use the default key `[source, table]`, which is exactly the key of
  the Spark asset that writes that silver table, so the graph connects without
  any mapping code. dbt tests become Dagster asset checks (68 of them).
- The tick chain (raw, bronze, clean, bars) is partitioned by weekday.
  Each step rewrites only its partition's day.
- Everything runs with the in-process executor. The Spark steps then share
  one JVM. With one process per step, each would pay about 10 seconds to start
  Spark, and 11 Spark steps would spend about 2 minutes just starting.

## Why Dagster over Airflow

Airflow schedules tasks; its unit is "run this function". Dagster's unit is
the table the function produces, which is what I care about here: which
version of `research_features_daily` a result came from, and what is upstream
of it. The dbt integration also differs. In Dagster each dbt model is its own
node with its own checks; in Airflow the usual setup is one task that runs
`dbt build`.

## Schedules

One weekly schedule (Saturday 06:00 New York) refreshes everything except
ticks. EDGAR's bulk zip and the ALFRED pulls are cached for 7 days, so a daily
run would mostly reuse the cache. The tick partitions have no schedule: they
are generated from historical bars, so they are backfilled on demand. There is
no live feed to keep up with.

## What I chose not to do

- IO managers. Assets write their Delta tables themselves and Dagster tracks
  lineage and metadata. An IO manager would move data through Dagster, which
  makes sense for in-memory Python objects but not for tables written by Spark.
- Sensors on new raw files. The sources are pulled on a schedule, so there is
  nothing to sense.
- Dagster+ / cloud deployment. `make dagster` runs the UI locally.
