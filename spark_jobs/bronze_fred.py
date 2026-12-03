"""Bronze: ALFRED vintage pages -> Delta.

bronze/fred_observations   one row per (series, observation date, real-time period)
bronze/fred_series         series metadata

Values stay strings here: FRED writes "." for a missing observation, and bronze
keeps what the source said. Silver turns them into doubles.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.lake import Lake
from common.raw_zone import list_raw
from spark_jobs.io import append, unloaded, with_file_metadata

SOURCE = "fred_alfred"

OBSERVATIONS = T.StructType(
    [
        T.StructField("count", T.LongType()),
        T.StructField("offset", T.LongType()),
        T.StructField(
            "observations",
            T.ArrayType(
                T.StructType(
                    [
                        T.StructField("realtime_start", T.StringType()),
                        T.StructField("realtime_end", T.StringType()),
                        T.StructField("date", T.StringType()),
                        T.StructField("value", T.StringType()),
                    ]
                )
            ),
        ),
    ]
)
SERIES = T.StructType(
    [
        T.StructField(
            "seriess",
            T.ArrayType(
                T.StructType(
                    [
                        T.StructField("id", T.StringType()),
                        T.StructField("title", T.StringType()),
                        T.StructField("frequency_short", T.StringType()),
                        T.StructField("units_short", T.StringType()),
                        T.StructField("seasonal_adjustment_short", T.StringType()),
                        T.StructField("last_updated", T.StringType()),
                    ]
                )
            ),
        )
    ]
)


def run(spark: SparkSession, lake: Lake) -> dict[str, int]:
    obs_path = lake.bronze("fred_observations")
    obs_files = unloaded(
        spark, obs_path, list_raw(lake, "fred", "series_observations", "*_p*.json")
    )
    if obs_files:
        pages = with_file_metadata(
            spark.read.schema(OBSERVATIONS)
            .option("multiLine", True)
            .json([str(f.path) for f in obs_files]),
            SOURCE,
        )
        rows = pages.select(
            F.regexp_extract("_file", r"/([A-Z0-9]+)_p\d+\.json$", 1).alias("series_id"),
            F.explode("observations").alias("o"),
            "_source",
            "_ingested_at",
            "_file",
        ).select(
            "series_id",
            F.col("o.date").alias("observation_date"),
            F.col("o.realtime_start").alias("realtime_start"),
            F.col("o.realtime_end").alias("realtime_end"),
            F.col("o.value").alias("value"),
            "_source",
            "_ingested_at",
            "_file",
        )
        append(rows, obs_path)

    series_path = lake.bronze("fred_series")
    series_files = unloaded(spark, series_path, list_raw(lake, "fred", "series", "*.json"))
    if series_files:
        meta = with_file_metadata(
            spark.read.schema(SERIES)
            .option("multiLine", True)
            .json([str(f.path) for f in series_files]),
            SOURCE,
        ).select(F.explode("seriess").alias("s"), "_source", "_ingested_at", "_file")
        append(
            meta.select(
                F.col("s.id").alias("series_id"),
                F.col("s.title").alias("title"),
                F.col("s.frequency_short").alias("frequency"),
                F.col("s.units_short").alias("units"),
                F.col("s.seasonal_adjustment_short").alias("seasonal_adjustment"),
                F.col("s.last_updated").alias("last_updated"),
                "_source",
                "_ingested_at",
                "_file",
            ),
            series_path,
        )
    return {"observation_files": len(obs_files), "series_files": len(series_files)}
