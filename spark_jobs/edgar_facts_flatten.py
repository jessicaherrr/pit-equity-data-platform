"""Silver: flatten EDGAR companyfacts into one row per reported fact.

silver/edgar_facts   one row per (cik, taxonomy, concept, unit, period, accession, value)

The bronze row for a company holds facts.{taxonomy}.{concept}.units.{unit}[].
Four explodes turn that into rows. Each fact keeps the filing it came from
(accession, form, filed date), so a number that was reported in three filings
appears three times. That repetition is the raw material for restatement
tracking, so nothing is collapsed here.

Partitioning: by filed_year. I considered the alternatives:
  - concept has ~15,000 distinct values across all filers, almost all tiny. That
    would mean tens of thousands of small files.
  - cik is worse (~18,000 values).
  - filed_year has ~18 values of similar size, matches how new data arrives (each
    nightly snapshot only adds facts to the current year), and lets "what was
    filed in 2020" queries skip the rest.
Within partitions I Z-order by (concept, cik), because the next job filters on a
few concepts for a few hundred CIKs, and Z-ordering lets it skip most files.

Incremental loads: each companyfacts.zip is a full snapshot, so most of its facts
are already in silver. New snapshots are MERGEd on a hash of the fact, inserting
only facts not seen before. first_seen_at records which snapshot a fact first
appeared in. That is a third time axis next to the period and the filing date:
when this system learned about the fact. The last processed snapshot is kept as
a table-property watermark.
"""

import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.lake import Lake
from spark_jobs.io import get_watermark, read_delta, set_watermark, table_exists

log = logging.getLogger(__name__)


def flatten(companyfacts: DataFrame) -> DataFrame:
    taxonomies = companyfacts.select(
        "cik", "_ingested_at", F.explode("facts").alias("taxonomy", "concepts")
    )
    concepts = taxonomies.select(
        "cik", "_ingested_at", "taxonomy", F.explode("concepts").alias("concept", "detail")
    )
    units = concepts.select(
        "cik",
        "_ingested_at",
        "taxonomy",
        "concept",
        F.explode("detail.units").alias("unit", "facts"),
    )
    facts = units.select(
        "cik", "_ingested_at", "taxonomy", "concept", "unit", F.explode("facts").alias("f")
    )
    flat = facts.select(
        "cik",
        "taxonomy",
        "concept",
        "unit",
        F.to_date("f.start").alias("period_start"),
        F.to_date("f.end").alias("period_end"),
        F.col("f.val").alias("value"),
        F.col("f.accn").alias("accession"),
        F.col("f.fy").alias("fiscal_year"),
        F.col("f.fp").alias("fiscal_period"),
        F.col("f.form").alias("form"),
        F.to_date("f.filed").alias("filed_date"),
        F.col("f.frame").alias("frame"),
        F.col("_ingested_at").alias("first_seen_at"),
    )
    key = F.sha2(
        F.concat_ws(
            "|",
            "cik",
            "taxonomy",
            "concept",
            "unit",
            F.coalesce(F.col("period_start").cast("string"), F.lit("")),
            "period_end",
            "accession",
            F.col("value").cast("string"),
        ),
        256,
    )
    return flat.withColumn("fact_key", key).withColumn("filed_year", F.year("filed_date"))


def dedupe(facts: DataFrame) -> DataFrame:
    """A company file can list the same fact twice; keep one copy per fact_key."""
    w = Window.partitionBy("fact_key").orderBy("frame")
    return facts.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def merge_snapshot(spark: SparkSession, target: str, snapshot: DataFrame) -> int:
    new_facts = dedupe(flatten(snapshot))
    if not table_exists(spark, target):
        new_facts.write.format("delta").partitionBy("filed_year").save(target)
        return read_delta(spark, target).count()
    (
        DeltaTable.forPath(spark, target)
        .alias("t")
        .merge(
            new_facts.alias("s"),
            # filed_year is in the condition so matching can be done partition by partition.
            "t.filed_year = s.filed_year and t.fact_key = s.fact_key",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    metrics = DeltaTable.forPath(spark, target).history(1).first()["operationMetrics"]
    return int(metrics.get("numTargetRowsInserted", 0))


def run(spark: SparkSession, lake: Lake) -> dict[str, int]:
    """Process unprocessed snapshots oldest first, as a nightly job would have."""
    target = lake.silver("edgar_facts")
    bronze = read_delta(spark, lake.bronze("sec_companyfacts"))
    watermark = get_watermark(spark, target)
    if watermark:
        bronze = bronze.where(F.col("_ingested_at") > F.lit(watermark))
    snapshots = sorted(r[0] for r in bronze.select("_ingested_at").distinct().collect())

    inserted = []
    for snapshot in snapshots:
        n = merge_snapshot(spark, target, bronze.where(F.col("_ingested_at") == F.lit(snapshot)))
        set_watermark(spark, target, snapshot)
        inserted.append(n)
        log.info("edgar_facts: snapshot %s added %d facts", snapshot, n)
    if snapshots:
        spark.sql(f"optimize delta.`{target}` zorder by (concept, cik)")
    return {"snapshots": len(snapshots), "inserted_per_snapshot": inserted}
