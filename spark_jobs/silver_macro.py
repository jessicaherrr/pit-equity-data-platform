"""Silver: macro observations with their full vintage history.

silver/macro_vintages   one row per (series, observation date, vintage)

Each ALFRED download contains the complete vintage history, so the newest
download of a series replaces older ones (older raw files stay in the raw zone).

ALFRED's realtime_end is inclusive (the last day a value was current). I store
half-open windows like every other table here: valid_from = realtime_start,
valid_to = realtime_end + 1 day, and 9999-12-31 for the current vintage.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.lake import Lake
from spark_jobs.io import latest_batch, overwrite, read_delta

OPEN_END = "9999-12-31"


def run(spark: SparkSession, lake: Lake) -> dict[str, int]:
    obs = latest_batch(read_delta(spark, lake.bronze("fred_observations")), ["series_id"])
    series = latest_batch(read_delta(spark, lake.bronze("fred_series")), ["series_id"]).select(
        "series_id", "title", "frequency", "units"
    )

    typed = obs.select(
        "series_id",
        F.to_date("observation_date").alias("observation_date"),
        F.to_date("realtime_start").alias("valid_from"),
        F.when(F.col("realtime_end") == OPEN_END, F.to_date(F.lit(OPEN_END)))
        .otherwise(F.date_add(F.to_date("realtime_end"), 1))
        .alias("valid_to"),
        # FRED writes "." for a missing value.
        F.when(F.col("value") == ".", None).otherwise(F.col("value").cast("double")).alias("value"),
        F.col("_ingested_at").alias("source_ingested_at"),
    ).dropDuplicates(["series_id", "observation_date", "valid_from"])

    w = Window.partitionBy("series_id", "observation_date").orderBy("valid_from")
    vintages = (
        typed.withColumn("release_number", F.row_number().over(w))
        .withColumn("is_first_release", F.col("release_number") == 1)
        .join(F.broadcast(series), "series_id", "left")
    )
    overwrite(vintages, lake.silver("macro_vintages"))
    return {"vintage_rows": read_delta(spark, lake.silver("macro_vintages")).count()}
