"""Bronze: synthetic trades and quotes -> Delta, partitioned by trade_date.

The generator writes one Parquet file per day and stream. Bronze enforces the
schema, adds trade_date (from the file name) and ingestion metadata, and appends.
Passing `dates` restricts the load to those days, which is how the Dagster
daily partitions call it.
"""

from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.lake import Lake
from common.raw_zone import RawFile, list_raw
from ingestion.tick_generator import QUOTE_SCHEMA, TRADE_SCHEMA
from spark_jobs.io import append, unloaded, with_file_metadata

SOURCE = "synthetic_tick_generator"


def _spark_schema(arrow_schema) -> str:
    types = {
        "string": "string",
        "int64": "bigint",
        "double": "double",
        "timestamp[us, tz=UTC]": "timestamp",
    }
    return ", ".join(f"{f.name} {types[str(f.type)]}" for f in arrow_schema)


def _for_dates(files: list[RawFile], dates: list[date] | None) -> list[RawFile]:
    if dates is None:
        return files
    wanted = {d.isoformat() for d in dates}
    return [f for f in files if f.path.stem.split("_")[-1] in wanted]


def load_stream(
    spark: SparkSession, lake: Lake, stream: str, schema: str, dates: list[date] | None
) -> int:
    path = lake.bronze(f"ticks_{stream}")
    todo = unloaded(
        spark, path, _for_dates(list_raw(lake, "synthetic", stream, "*.parquet"), dates)
    )
    if not todo:
        return 0
    df = with_file_metadata(spark.read.schema(schema).parquet(*[str(f.path) for f in todo]), SOURCE)
    df = df.withColumn(
        "trade_date", F.to_date(F.regexp_extract("_file", r"_(\d{4}-\d{2}-\d{2})\.parquet$", 1))
    )
    append(df, path, partition_by=["trade_date"])
    return len(todo)


def run(spark: SparkSession, lake: Lake, dates: list[date] | None = None) -> dict[str, int]:
    return {
        "trade_files": load_stream(spark, lake, "trades", _spark_schema(TRADE_SCHEMA), dates),
        "quote_files": load_stream(spark, lake, "quotes", _spark_schema(QUOTE_SCHEMA), dates),
    }
