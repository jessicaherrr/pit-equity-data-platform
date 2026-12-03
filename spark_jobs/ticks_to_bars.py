"""Silver: 1-minute bars and daily microstructure features from clean ticks.

silver/bars_1min              one row per (security, minute)
silver/microstructure_daily   one row per (security, trade_date)

Daily features: VWAP, trade count, realized volatility (from 1-minute log
returns), average quoted spread in bps, and order imbalance
(buy volume - sell volume) / total volume.

Buy or sell. Trades are classified with the Lee-Ready rule: above the prevailing
mid is a buy, below is a sell, and at the mid the tick test decides (up from
the previous trade price is a buy). That needs the quote in force at each trade:
an as-of join. Spark has no ASOF join, so I union trades and quotes, order by
time, and carry the last quote forward with last(..., ignorenulls) over a window.

Skew. That window has to be partitioned by symbol, and with real-looking volume
a handful of symbols hold most of the rows, so a few tasks do most of the
work. Two implementations, compared in docs/performance.md:

  baseline  window partitioned by symbol only. One task per symbol; the busiest
            symbol's task sets the runtime.
  tuned     time-bucket salting: partition by (symbol, day, 30-minute bucket),
            which cuts the busiest symbol into many tasks. The first trades in a
            bucket have no quote (and no previous trade) earlier in the same
            bucket, so I compute the last quote and last trade price of every
            bucket (a small aggregate), carry them forward to later buckets,
            broadcast that table, and use it as the fallback.

The pipeline uses baseline. On this laptop it was faster at both 10M and 100M
trades (docs/performance.md): a job takes at least max(largest task, total
work / cores), and with 4 to 10 cores the busiest symbol's 33% share is not far
above an even share, so salting's extra aggregation and join cost more than the
skew does. On a cluster with dozens of cores the same 33% task would set the
runtime, and tuned is the version to run. Both produce identical results; a
unit test and the benchmark check that.
"""

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.lake import Lake
from spark_jobs.io import read_delta, table_exists

BUCKET_SECONDS = 30 * 60
TRADING_DAYS_PER_YEAR = 252


def _bucket(ts_col: str = "ts") -> F.Column:
    local = F.from_utc_timestamp(ts_col, "America/New_York")
    seconds = F.hour(local) * 3600 + F.minute(local) * 60 + F.second(local)
    return F.floor(seconds / BUCKET_SECONDS).cast("int")


def _union(trades: DataFrame, quotes: DataFrame) -> DataFrame:
    t = trades.select(
        "security_id", "symbol", "trade_date", "ts", "seq", "price", "size",
        F.lit(1).alias("kind"), F.lit(None).cast("double").alias("bid"),
        F.lit(None).cast("double").alias("ask"),
    )  # fmt: skip
    q = quotes.select(
        "security_id", "symbol", "trade_date", "ts", "seq",
        F.lit(None).cast("double").alias("price"), F.lit(None).cast("long").alias("size"),
        F.lit(0).alias("kind"), "bid", "ask",
    )  # fmt: skip
    return t.unionByName(q)


def prevailing_quote(trades: DataFrame, quotes: DataFrame, mode: str) -> DataFrame:
    """Each trade with the bid/ask in force when it printed, and the previous trade price.

    Ordering by (ts, kind) puts a quote with the same timestamp as a trade before
    the trade, so it counts as prevailing.
    """
    rows = _union(trades, quotes)
    if mode == "baseline":
        partition = ["symbol"]
    elif mode == "tuned":
        rows = rows.withColumn("bucket", _bucket())
        partition = ["symbol", "trade_date", "bucket"]
    else:
        raise ValueError(mode)

    upto = Window.partitionBy(*partition).orderBy("ts", "kind", "seq")
    before = upto.rowsBetween(Window.unboundedPreceding, -1)
    upto = upto.rowsBetween(Window.unboundedPreceding, 0)
    with_quote = (
        rows.withColumn("bid", F.last("bid", ignorenulls=True).over(upto))
        .withColumn("ask", F.last("ask", ignorenulls=True).over(upto))
        .withColumn("prev_price", F.last("price", ignorenulls=True).over(before))
        .where("kind = 1")
    )
    if mode == "baseline":
        return with_quote.drop("kind")

    # Fallbacks for the first rows of each bucket, which have no quote or trade
    # earlier in their own bucket: the last quote and the last trade price of any
    # earlier bucket that day. One row per (symbol, day, bucket), small enough to
    # broadcast. Built from trades and quotes together, so a bucket with trades
    # but no quotes still gets a row.
    order = F.struct("ts", "kind", "seq")
    per_bucket = rows.groupBy("symbol", "trade_date", "bucket").agg(
        # max_by skips rows whose ordering is null, so each picks from one kind of row.
        F.max_by(F.struct("bid", "ask"), F.when(F.col("kind") == 0, order)).alias("last_quote"),
        F.max_by("price", F.when(F.col("kind") == 1, order)).alias("last_price"),
    )
    earlier = (
        Window.partitionBy("symbol", "trade_date")
        .orderBy("bucket")
        .rowsBetween(Window.unboundedPreceding, -1)
    )
    carried = per_bucket.select(
        "symbol",
        "trade_date",
        "bucket",
        F.last("last_quote", ignorenulls=True).over(earlier).alias("carry_quote"),
        F.last("last_price", ignorenulls=True).over(earlier).alias("carry_price"),
    )
    return (
        with_quote.join(F.broadcast(carried), ["symbol", "trade_date", "bucket"], "left")
        .withColumn("bid", F.coalesce("bid", "carry_quote.bid"))
        .withColumn("ask", F.coalesce("ask", "carry_quote.ask"))
        .withColumn("prev_price", F.coalesce("prev_price", "carry_price"))
        .drop("carry_quote", "carry_price", "bucket", "kind")
    )


def classify(trades_with_quote: DataFrame) -> DataFrame:
    """Lee-Ready: quote rule first, tick test at the mid."""
    mid = (F.col("bid") + F.col("ask")) / 2
    tick = F.signum(F.col("price") - F.col("prev_price"))
    side = (
        F.when(F.col("price") > mid, 1)
        .when(F.col("price") < mid, -1)
        .otherwise(F.coalesce(tick, F.lit(0)))
        .cast("int")
    )
    return trades_with_quote.withColumn("side", side)


def minute_bars(signed: DataFrame, quotes: DataFrame) -> DataFrame:
    order = F.struct("ts", "seq")
    minute = F.date_trunc("minute", F.from_utc_timestamp("ts", "America/New_York"))
    bars = (
        signed.withColumn("minute", minute)
        .groupBy("security_id", "symbol", "trade_date", "minute")
        .agg(
            F.min_by("price", order).alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", order).alias("close"),
            F.sum("size").alias("volume"),
            F.sum(F.col("price") * F.col("size")).alias("notional"),
            F.count("*").alias("trade_count"),
            F.sum(F.when(F.col("side") == 1, F.col("size")).otherwise(0)).alias("buy_volume"),
            F.sum(F.when(F.col("side") == -1, F.col("size")).otherwise(0)).alias("sell_volume"),
        )
        .withColumn("vwap", F.col("notional") / F.col("volume"))
    )
    spreads = (
        quotes.withColumn("minute", minute)
        .groupBy("symbol", "trade_date", "minute")
        .agg(
            F.avg((F.col("ask") - F.col("bid")) / ((F.col("ask") + F.col("bid")) / 2) * 1e4).alias(
                "avg_spread_bps"
            ),
            F.count("*").alias("quote_count"),
        )
    )
    return bars.join(spreads, ["symbol", "trade_date", "minute"], "left")


def daily_features(bars: DataFrame, rejected: DataFrame | None, late: DataFrame) -> DataFrame:
    by_minute = Window.partitionBy("security_id", "trade_date").orderBy("minute")
    with_ret = bars.withColumn("log_ret", F.log(F.col("close") / F.lag("close").over(by_minute)))
    daily = with_ret.groupBy("security_id", "symbol", "trade_date").agg(
        F.min_by("open", "minute").alias("open"),
        F.max("high").alias("high"),
        F.min("low").alias("low"),
        F.max_by("close", "minute").alias("close"),
        F.sum("volume").alias("volume"),
        (F.sum("notional") / F.sum("volume")).alias("vwap"),
        F.sum("trade_count").alias("trade_count"),
        F.sqrt(F.sum(F.col("log_ret") ** 2)).alias("realized_vol"),
        # Weighted by quote updates so busy minutes count more, like a plain average over quotes.
        (F.sum(F.col("avg_spread_bps") * F.col("quote_count")) / F.sum("quote_count")).alias(
            "avg_spread_bps"
        ),
        F.sum("buy_volume").alias("buy_volume"),
        F.sum("sell_volume").alias("sell_volume"),
    )
    daily = daily.withColumn(
        "realized_vol_annualized", F.col("realized_vol") * F.sqrt(F.lit(TRADING_DAYS_PER_YEAR))
    ).withColumn(
        "order_imbalance",
        (F.col("buy_volume") - F.col("sell_volume")) / (F.col("buy_volume") + F.col("sell_volume")),
    )
    daily = daily.join(late, ["security_id", "trade_date"], "left")
    if rejected is not None:
        daily = daily.join(rejected, ["security_id", "trade_date"], "left")
    return daily.withColumn("is_synthetic", F.lit(True))


def build(
    spark: SparkSession, lake: Lake, dates: list[date] | None, mode: str
) -> tuple[DataFrame, DataFrame]:
    trades = read_delta(spark, lake.silver("trades_clean"))
    quotes = read_delta(spark, lake.silver("quotes_clean"))
    rejected = read_delta(spark, lake.silver("trades_rejected"))
    if dates:
        trades, quotes, rejected = (
            df.where(F.col("trade_date").isin(dates)) for df in (trades, quotes, rejected)
        )

    signed = classify(prevailing_quote(trades, quotes, mode))
    bars = minute_bars(signed, quotes)
    late = trades.groupBy("security_id", "trade_date").agg(
        F.sum(F.col("is_late_report").cast("int")).alias("late_report_count")
    )
    rejected_counts = (
        rejected.groupBy("security_id", "trade_date")
        .pivot(
            "reason_code",
            [
                "duplicate",
                "non_positive_price",
                "non_positive_size",
                "outside_regular_session",
                "price_outlier",
            ],
        )
        .agg(F.count(F.lit(1)))
    )
    rejected_counts = rejected_counts.select(
        "security_id",
        "trade_date",
        *[
            F.coalesce(F.col(c), F.lit(0)).alias(f"rejected_{c}")
            for c in rejected_counts.columns[2:]
        ],
    )
    return bars, daily_features(bars, rejected_counts, late)


def _write(df: DataFrame, path: str, dates: list[date] | None) -> None:
    writer = df.write.format("delta").mode("overwrite").partitionBy("trade_date")
    if dates and table_exists(df.sparkSession, path):
        days = ", ".join(f"'{d.isoformat()}'" for d in dates)
        writer = writer.option("replaceWhere", f"trade_date in ({days})")
    writer.save(path)


def run(
    spark: SparkSession, lake: Lake, dates: list[date] | None = None, mode: str = "baseline"
) -> dict[str, int]:
    bars, daily = build(spark, lake, dates, mode)
    _write(bars, lake.silver("bars_1min"), dates)
    _write(daily, lake.silver("microstructure_daily"), dates)
    return {"daily_rows": read_delta(spark, lake.silver("microstructure_daily")).count()}
