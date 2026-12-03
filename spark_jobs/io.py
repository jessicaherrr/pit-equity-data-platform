"""Reading and writing lake tables from Spark."""

from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.raw_zone import RawFile

INGESTED_AT_PATTERN = r"ingested_at=(\d{8}T\d{6}Z)"


def table_exists(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def read_delta(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def ingested_at_from_path(path_col: Column) -> Column:
    """Parse the raw batch timestamp out of a raw-zone file path."""
    return F.to_timestamp(
        F.regexp_extract(path_col, INGESTED_AT_PATTERN, 1), "yyyyMMdd'T'HHmmss'Z'"
    )


def with_file_metadata(df: DataFrame, source: str) -> DataFrame:
    """Ingestion metadata for DataFrames read straight from raw files by Spark."""
    # Spark reports a URI (file:///...); store a plain path so it matches driver-built rows.
    path = F.regexp_replace(F.col("_metadata.file_path"), "^file:(//)?", "")
    return (
        df.withColumn("_source", F.lit(source))
        .withColumn("_ingested_at", ingested_at_from_path(path))
        .withColumn("_file", path)
    )


def with_static_metadata(df: DataFrame, source: str, raw: RawFile) -> DataFrame:
    """Ingestion metadata for DataFrames built on the driver from one raw file."""
    return (
        df.withColumn("_source", F.lit(source))
        # A string, parsed in the session time zone (UTC). A Python datetime would be
        # converted through the machine's local zone instead.
        .withColumn(
            "_ingested_at", F.lit(raw.ingested_at.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")
        )
        .withColumn("_file", F.lit(str(raw.path)))
    )


def unloaded(spark: SparkSession, table_path: str, files: list[RawFile]) -> list[RawFile]:
    """Raw files that are not in the bronze table yet.

    Bronze loads are incremental and idempotent: a file whose path is already in
    `_file` is skipped, so re-running a job after a partial failure only loads
    what is missing.
    """
    if not files or not table_exists(spark, table_path):
        return files
    loaded = {
        r["_file"] for r in read_delta(spark, table_path).select("_file").distinct().collect()
    }
    return [f for f in files if str(f.path) not in loaded]


def append(df: DataFrame, path: str, partition_by: list[str] | None = None) -> None:
    writer = df.write.format("delta").mode("append")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)


def overwrite(df: DataFrame, path: str, partition_by: list[str] | None = None) -> None:
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)


def latest_batch(df: DataFrame, keys: list[str]) -> DataFrame:
    """Keep each key's rows from its newest raw batch only.

    With no keys, keep the newest batch overall.
    """
    if not keys:
        newest = df.agg(F.max("_ingested_at").alias("_newest"))
        return df.join(F.broadcast(newest), F.col("_ingested_at") == F.col("_newest")).drop(
            "_newest"
        )
    return (
        df.withColumn("_newest", F.max("_ingested_at").over(Window.partitionBy(*keys)))
        .where(F.col("_ingested_at") == F.col("_newest"))
        .drop("_newest")
    )


def get_watermark(spark: SparkSession, path: str) -> datetime | None:
    """High-water mark kept as a Delta table property ('pit.watermark')."""
    if not table_exists(spark, path):
        return None
    props = spark.sql(f"describe detail delta.`{path}`").first()["properties"]
    value = props.get("pit.watermark")
    return datetime.fromisoformat(value) if value else None


def set_watermark(spark: SparkSession, path: str, value: datetime) -> None:
    spark.sql(
        f"alter table delta.`{path}` set tblproperties ('pit.watermark' = '{value.isoformat()}')"
    )
