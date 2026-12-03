"""Silver: daily prices with my own split/dividend adjustment, next to the vendor's.

silver/prices_daily        one row per (security_id, date)
silver/corporate_actions   one row per split or dividend

Tiingo sends raw OHLCV, a dividend amount (divCash) and a split ratio
(splitFactor) on each ex-date, plus its own adjusted prices. I keep the raw
prices and compute the adjustment myself, then carry the vendor's number
alongside so dbt can test that they agree.

Backward adjustment, the convention most vendors use:
  - a dividend D on ex-date E multiplies every earlier price by (1 - D / C), where
    C is the previous close put on the same share basis as E (divided by E's split ratio)
  - a k-for-1 split on E multiplies every earlier price by 1/k
  - adj_factor(t) is the product of the event factors of all ex-dates after t, so the
    latest price is never adjusted and history is rescaled each time an event happens

Spark has no product aggregate, so the product is exp(sum(log(factor))) over
the rows after the current one.

cum_split_factor is the forward product of split ratios up to and including t
(shares today per share at the start of the history). dbt uses it to put share
counts reported before a split on the same basis as prices after it.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.lake import Lake
from spark_jobs.io import overwrite, read_delta

PRICE_KEY = ["ticker", "date"]


def latest_prices(bronze: DataFrame) -> DataFrame:
    """One row per (ticker, date): the newest download wins.

    Re-downloads overlap the old files. The newest copy carries the vendor's
    current adjusted prices, which get re-based after every new dividend.
    """
    w = Window.partitionBy(*PRICE_KEY).orderBy(F.col("_ingested_at").desc())
    return bronze.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def adjust(prices: DataFrame) -> DataFrame:
    """Add adjustment factors, adjusted prices and daily total returns. Needs security_id."""
    by_date = Window.partitionBy("security_id").orderBy("date")
    after = by_date.rowsBetween(1, Window.unboundedFollowing)
    up_to_now = by_date.rowsBetween(Window.unboundedPreceding, 0)

    split = F.coalesce(F.col("split_factor"), F.lit(1.0))
    dividend = F.coalesce(F.col("div_cash"), F.lit(0.0))
    prev_close_same_basis = F.lag("close").over(by_date) / split
    dividend_factor = F.when(
        (dividend > 0) & prev_close_same_basis.isNotNull(), 1 - dividend / prev_close_same_basis
    ).otherwise(1.0)

    df = prices.withColumn("prev_close", F.lag("close").over(by_date)).withColumn(
        "event_factor", dividend_factor / split
    )
    df = df.withColumn(
        "adj_factor", F.exp(F.coalesce(F.sum(F.log("event_factor")).over(after), F.lit(0.0)))
    ).withColumn("cum_split_factor", F.exp(F.sum(F.log(split)).over(up_to_now)))

    for col in ("open", "high", "low", "close"):
        df = df.withColumn(f"adj_{col}", F.col(col) * F.col("adj_factor"))
    return (
        df.withColumn("vendor_adj_factor", F.col("vendor_adj_close") / F.col("close"))
        .withColumn("adj_vs_vendor_rel_diff", F.col("adj_close") / F.col("vendor_adj_close") - 1)
        .withColumn("ret_1d", F.col("adj_close") / F.lag("adj_close").over(by_date) - 1)
    )


def corporate_actions(adjusted: DataFrame) -> DataFrame:
    splits = adjusted.where("split_factor is not null and split_factor != 1").select(
        "security_id",
        F.col("date").alias("ex_date"),
        F.lit("split").alias("action_type"),
        F.col("split_factor").alias("value"),
        "prev_close",
        (1 / F.col("split_factor")).alias("price_factor"),
    )
    dividends = adjusted.where("div_cash > 0").select(
        "security_id",
        F.col("date").alias("ex_date"),
        F.lit("dividend").alias("action_type"),
        F.col("div_cash").alias("value"),
        "prev_close",
        (F.col("event_factor") * F.col("split_factor")).alias("price_factor"),
    )
    return splits.unionByName(dividends)


def run(spark: SparkSession, lake: Lake) -> dict[str, int]:
    bronze = read_delta(spark, lake.bronze("tiingo_prices")).withColumnRenamed(
        "adj_close", "vendor_adj_close"
    )
    master = read_delta(spark, lake.silver("security_master")).select(
        "security_id", "tiingo_ticker"
    )
    prices = latest_prices(bronze).join(
        F.broadcast(master), F.col("ticker") == F.col("tiingo_ticker"), "inner"
    )
    adjusted = adjust(prices).cache()

    out = adjusted.select(
        "security_id",
        "ticker",
        "date",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "div_cash",
        "split_factor",
        "adj_factor",
        "adj_open",
        "adj_high",
        "adj_low",
        "adj_close",
        "cum_split_factor",
        "ret_1d",
        "vendor_adj_close",
        "vendor_adj_factor",
        "adj_vs_vendor_rel_diff",
        F.col("_ingested_at").alias("source_ingested_at"),
    )
    overwrite(out, lake.silver("prices_daily"))
    overwrite(corporate_actions(adjusted), lake.silver("corporate_actions"))
    rows = out.count()
    adjusted.unpersist()
    return {"price_rows": rows}
