"""Silver: point-in-time fundamentals, every version of every number.

silver/fundamentals_pit   one row per (security, metric, period, filing)

Steps:
1. Keep only the curated concepts in config/fundamentals.yml (broadcast join
   with a 16-row mapping table).
2. Map CIK -> security with security_cik_history, using the filing date, so a
   successor issuer's filings land on the same security as its predecessor's.
3. Classify each duration fact by length (quarter / annual / other).
   Instant facts are balances on a date.
4. Pick one concept per (security, metric, filing, period): the first concept in
   the config's priority list that the filing reports.
5. Attach the filing's acceptance time from the submissions files and derive
   known_date: the first date a close-of-day backtest may use the number.
6. Number the versions of each (security, metric, period) by known_date and flag
   restatements: a version whose value differs from the previous one.

known_date. EDGAR's acceptanceDateTime ends in "Z" but is Eastern time; the
filing date it assigns (filings accepted after 17:30 ET get the next business
day) only makes sense that way. A filing accepted before the 16:00 close is
usable at that day's close. After the close, it is usable from the next day.
I add one calendar day and let the ASOF join in dbt move it to the next trading
day. With no acceptance time I fall back to filed_date + 1, which is never too early.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.lake import Lake
from common.settings import load_config
from spark_jobs.io import latest_batch, overwrite, read_delta

# Two versions within this relative distance count as the same number (XBRL
# values are exact, but some filers re-report a rounded figure).
RESTATEMENT_TOLERANCE = 1e-4


def concept_map(spark: SparkSession) -> DataFrame:
    rows = []
    for metric, spec in load_config("fundamentals")["metrics"].items():
        for priority, qualified in enumerate(spec["concepts"]):
            taxonomy, concept = qualified.split(":")
            rows.append((taxonomy, concept, spec["unit"], metric, spec["kind"], priority))
    return spark.createDataFrame(
        rows,
        "taxonomy string, concept string, unit string, metric string, kind string, priority int",
    )


def classify_periods(facts: DataFrame) -> DataFrame:
    bands = load_config("fundamentals")["period_types"]
    days = F.datediff("period_end", "period_start") + 1
    q_lo, q_hi = bands["quarter"]
    a_lo, a_hi = bands["annual"]
    return (
        facts.withColumn("period_days", F.when(F.col("kind") == "duration", days))
        .withColumn(
            "period_type",
            F.when(F.col("kind") == "instant", "instant")
            .when(F.col("period_days").between(q_lo, q_hi), "quarter")
            .when(F.col("period_days").between(a_lo, a_hi), "annual")
            .otherwise("other"),
        )
        # A duration concept without a start (or an instant with one) is malformed.
        .where(
            ((F.col("kind") == "duration") & F.col("period_start").isNotNull())
            | ((F.col("kind") == "instant") & F.col("period_start").isNull())
        )
    )


def pick_concept(facts: DataFrame) -> DataFrame:
    """One value per (security, metric, filing, period).

    Ties inside one concept (the same period reported twice with different
    values) are rare; I prefer the fact SEC assigned a frame to, then the larger value.
    """
    w = Window.partitionBy(
        "security_id", "metric", "accession", "period_start", "period_end"
    ).orderBy("priority", F.col("frame").isNull(), F.col("value").desc())
    return facts.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def with_known_date(facts: DataFrame, filings: DataFrame) -> DataFrame:
    accepted = (
        latest_batch(filings, ["accession_number"])
        .select(
            F.col("accession_number").alias("accession"),
            # Wall-clock Eastern time; the trailing Z is dropped on purpose.
            F.to_timestamp(
                F.substring("acceptance_datetime", 1, 19), "yyyy-MM-dd'T'HH:mm:ss"
            ).alias("accepted_et"),
        )
        .dropDuplicates(["accession"])
    )
    df = facts.join(accepted, "accession", "left")
    after_close = F.hour("accepted_et") >= 16
    known = F.when(F.col("accepted_et").isNull(), F.date_add("filed_date", 1)).otherwise(
        F.date_add(F.to_date("accepted_et"), F.when(after_close, 1).otherwise(0))
    )
    return (
        df.withColumn("accepted_at", F.to_utc_timestamp("accepted_et", "America/New_York"))
        .withColumn("known_date", F.greatest(known, F.col("filed_date")))
        .withColumn(
            "known_date_source",
            F.when(F.col("accepted_et").isNull(), "filed_date_plus_1").otherwise("acceptance_time"),
        )
        .drop("accepted_et")
    )


def number_versions(facts: DataFrame) -> DataFrame:
    w = Window.partitionBy(
        "security_id", "metric", "period_type", "period_start", "period_end"
    ).orderBy("known_date", "accepted_at", "accession")
    prior = F.lag("value").over(w)
    changed = F.abs(F.col("value") - F.col("prior_value")) > RESTATEMENT_TOLERANCE * F.greatest(
        F.abs(F.col("prior_value")), F.lit(1.0)
    )
    return (
        facts.withColumn("version_number", F.row_number().over(w))
        .withColumn("prior_value", prior)
        .withColumn("is_restatement", F.coalesce(changed, F.lit(False)))
    )


def run(spark: SparkSession, lake: Lake) -> dict[str, int]:
    facts = read_delta(spark, lake.silver("edgar_facts"))
    cik_history = read_delta(spark, lake.silver("security_cik_history"))
    filings = read_delta(spark, lake.bronze("sec_filings"))

    curated = facts.join(F.broadcast(concept_map(spark)), ["taxonomy", "concept", "unit"])
    mapped = curated.join(
        F.broadcast(cik_history.withColumnRenamed("cik", "map_cik")),
        (F.col("cik") == F.col("map_cik"))
        & (F.col("filed_date") >= F.col("valid_from"))
        & (F.col("filed_date") < F.col("valid_to")),
    ).drop("map_cik", "valid_from", "valid_to")

    pit = number_versions(with_known_date(pick_concept(classify_periods(mapped)), filings))
    out = pit.select(
        "security_id",
        "cik",
        "metric",
        "taxonomy",
        "concept",
        "unit",
        "period_type",
        "period_start",
        "period_end",
        "period_days",
        "value",
        "prior_value",
        "is_restatement",
        "version_number",
        "accession",
        "form",
        "fiscal_year",
        "fiscal_period",
        "filed_date",
        "accepted_at",
        "known_date",
        "known_date_source",
        "first_seen_at",
    )
    overwrite(out, lake.silver("fundamentals_pit"))
    return {"versions": read_delta(spark, lake.silver("fundamentals_pit")).count()}
