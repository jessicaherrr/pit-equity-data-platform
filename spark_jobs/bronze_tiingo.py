"""Bronze: Tiingo raw files -> Delta.

bronze/tiingo_prices             one row per (ticker, date, raw batch)
bronze/tiingo_supported_tickers  Tiingo's listing file, one row per listing per download
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.lake import Lake
from common.raw_zone import list_raw
from ingestion.tiingo import parse_supported_tickers
from spark_jobs.io import append, unloaded, with_file_metadata, with_static_metadata

SOURCE = "tiingo"

PRICE = T.StructType(
    [
        T.StructField("date", T.StringType()),
        T.StructField("open", T.DoubleType()),
        T.StructField("high", T.DoubleType()),
        T.StructField("low", T.DoubleType()),
        T.StructField("close", T.DoubleType()),
        T.StructField("volume", T.LongType()),
        T.StructField("adjOpen", T.DoubleType()),
        T.StructField("adjHigh", T.DoubleType()),
        T.StructField("adjLow", T.DoubleType()),
        T.StructField("adjClose", T.DoubleType()),
        T.StructField("adjVolume", T.LongType()),
        T.StructField("divCash", T.DoubleType()),
        T.StructField("splitFactor", T.DoubleType()),
    ]
)


def run(spark: SparkSession, lake: Lake) -> dict[str, int]:
    prices_path = lake.bronze("tiingo_prices")
    price_files = unloaded(spark, prices_path, list_raw(lake, "tiingo", "prices", "*.json"))
    if price_files:
        # Each file is one JSON array; multiLine makes every element a row.
        raw = with_file_metadata(
            spark.read.schema(PRICE)
            .option("multiLine", True)
            .json([str(f.path) for f in price_files]),
            SOURCE,
        )
        append(
            raw.select(
                # The ticker is only in the file name (the request), not in the payload.
                F.regexp_extract("_file", r"/([^/]+)\.json$", 1).alias("ticker"),
                F.to_date(F.substring("date", 1, 10)).alias("date"),
                "open",
                "high",
                "low",
                "close",
                "volume",
                F.col("adjOpen").alias("adj_open"),
                F.col("adjHigh").alias("adj_high"),
                F.col("adjLow").alias("adj_low"),
                F.col("adjClose").alias("adj_close"),
                F.col("adjVolume").alias("adj_volume"),
                F.col("divCash").alias("div_cash"),
                F.col("splitFactor").alias("split_factor"),
                "_source",
                "_ingested_at",
                "_file",
            ),
            prices_path,
        )

    listings_path = lake.bronze("tiingo_supported_tickers")
    listing_files = unloaded(
        spark, listings_path, list_raw(lake, "tiingo", "supported_tickers", "supported_tickers.zip")
    )
    for raw in listing_files:
        listings = parse_supported_tickers(raw.path.read_bytes())
        df = spark.createDataFrame(
            [(x.ticker, x.exchange, x.asset_type, x.start, x.end) for x in listings],
            "ticker string, exchange string, asset_type string, start_date date, end_date date",
        )
        append(with_static_metadata(df, SOURCE, raw), listings_path)
    return {"price_files": len(price_files), "listing_files": len(listing_files)}
