# 0002: Delta Lake for bronze and silver

Status: accepted

## Context

Bronze and silver need four things that plain Parquet folders do not give me:

1. Incremental merges. Each companyfacts.zip is a full snapshot, and most of
   its facts are already in silver. I want to insert only the new ones, as one
   atomic step.
2. Idempotent partition rewrites. Re-running one day of ticks must replace that
   day and leave the others alone, even if the job dies halfway.
3. A record of what a table looked like when a backtest ran.
4. A format DuckDB can read without a copy (see ADR 0001).

## Decision

All bronze and silver tables are Delta tables, written by Spark through
`delta-spark` and addressed by path.

## How each need is met

- `edgar_facts` uses `MERGE ... WHEN NOT MATCHED THEN INSERT` on a hash of the
  fact. The second fixture snapshot inserts exactly 1 new fact out of 28,365.
- The tick tables are partitioned by `trade_date` and written with
  `replaceWhere`. A failed write leaves the previous version in place,
  because a Delta commit is atomic.
- Every write is a new table version, so `describe history` and time travel
  (`versionAsOf`) answer "which silver did this research run read?".
- The last processed snapshot is stored as a table property
  (`pit.watermark`), so the watermark lives with the data it describes.
- `OPTIMIZE ... ZORDER BY (concept, cik)` keeps the file skipping useful
  for the next job, which reads a few concepts for a few hundred CIKs.

## Trade-offs

delta-spark versions are tied to Spark versions, so the two are pinned together
in `pyproject.toml`.

DuckDB's Delta reader trails the Delta protocol. I keep to default table
features. If I turned on deletion vectors or column mapping, I would need to
check the reader first.

## What I chose not to do

- Apache Iceberg. It is a good choice too, but it wants a catalog (REST,
  Hive or similar), even locally. Delta works with plain paths, which keeps
  the local setup to one `pip install`.
- A metastore. Tables are addressed by path. On Databricks they would live in
  Unity Catalog.
- `VACUUM` and retention policies. Old versions are kept. On a laptop at
  small scale that costs a few GB; in production it would need a policy.
