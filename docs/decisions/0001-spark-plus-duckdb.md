# 0001: Spark for raw to silver, DuckDB and dbt for gold

Status: accepted

## Context

The platform has two kinds of work with different shapes.

The first is heavy and mostly row-wise: flattening SEC's companyfacts.zip
(about 1.3 GB compressed, every XBRL fact for every filer), and cleaning and
barring synthetic ticks (10M trades at `small` scale, 500M+ at `large`). This is
where the data is bigger than memory on a 16 GB laptop and where partitioning
and skew decide whether a job finishes.

The second is relational modeling on much smaller data. After silver, the
biggest gold table is one row per security per trading day: about 460 names
times 4,000 days, under 2M rows. The work here is joins, window functions and
tests, and the most important operation is the as-of join: "the latest value
known on or before this date".

## Decision

Spark (local mode, with Delta Lake) does raw to bronze to silver. dbt on DuckDB
builds gold from the silver Delta tables, which DuckDB reads in place with its
`delta` extension (`delta_scan`). Nothing is copied between the engines.

## Why

Spark is the right tool for the first kind of work: it spills to disk, it
partitions, and its execution model (shuffles, broadcast joins, adaptive query
execution) is the one used on real clusters. I wanted the tick job's skew
problem to be visible and measurable the way it would be on Databricks. (The
measurement turned out to favor the simple version on a laptop; see
performance.md.)

For gold, DuckDB has two things Spark SQL does not. One is `ASOF JOIN`, which
turns every point-in-time lookup into one readable line instead of a union,
window and filter. The other is speed on small data: `dbt build` runs 105
models and tests in about 3 seconds on the fixture. dbt gives me
tested, documented SQL models and a dependency graph Dagster can read.

## Trade-offs

Two engines means two SQL dialects. The Spark jobs are PySpark DataFrame code
and the dbt models are DuckDB SQL, so the same idea can look different in the
two layers. I accept that because the layers do different jobs.

DuckDB's Delta reader is read-only and supports fewer Delta features than
Spark. I write Delta tables with default features only (no deletion vectors),
so the reader can handle everything I write.

DuckDB is single-node. If gold grew to billions of rows, this would be the
part to move.

To be fair to the alternative: DuckDB alone could probably process the
`small` tick scale on a laptop. I chose Spark because the point of that part
of the project is the distributed patterns (partitioning, skew, broadcast),
and those only show up in an engine that distributes.

## What I chose not to do

- dbt on Spark (`dbt-spark`). It needs a Thrift server or a cluster, and
  Spark SQL has no ASOF join.
- Copying silver into DuckDB tables. `delta_scan` reads the files directly,
  so there is one copy of the data and no sync step to get wrong.

## How this maps to Databricks and BigQuery

| Here | Databricks | BigQuery |
|---|---|---|
| Spark local mode, `config/spark.yml` profiles | Jobs compute or serverless; the profiles become cluster policies | Dataproc Serverless for the Spark jobs, or rewrite them as BigQuery SQL |
| Delta tables at `data/silver/...` paths | Delta tables in Unity Catalog | BigLake tables over Iceberg or Delta, or native tables |
| Bronze loads that skip files already seen (`_file` column) | Auto Loader | Load jobs or the Storage Write API, with a loaded-files table |
| `replaceWhere` rewrites of one day's ticks | Same Delta API | Partition overwrite with `WRITE_TRUNCATE` on a partition decorator |
| `OPTIMIZE ... ZORDER BY (concept, cik)` | Same, or liquid clustering | Clustered tables on `(concept, cik)` |
| dbt-duckdb | dbt-databricks | dbt-bigquery |
| DuckDB `ASOF JOIN` | No ASOF keyword in Spark SQL; a range join plus `qualify row_number()`, or the union-and-`last(ignorenulls)` pattern from `ticks_to_bars.py` | As far as I know no ASOF keyword either; the same two patterns work |
| Dagster | Databricks Workflows, or Dagster calling Databricks jobs | Cloud Composer, or Dagster |

The gold SQL is the part that would need the most rewriting: every ASOF join
becomes one of the two patterns above. That is why each one is in its own
named CTE with a comment saying what it looks up.
