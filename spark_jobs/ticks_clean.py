"""Silver: clean synthetic trades and quotes, with a reason code for every rejected row.

silver/trades_clean, silver/trades_rejected
silver/quotes_clean, silver/quotes_rejected
silver/tick_quality       rows and volume rejected per (date, symbol, stream, reason)

Rejected rows go to a quarantine table instead of disappearing, so every
row in bronze ends up in exactly one of clean or rejected (dbt tests that).

Trades, first matching reason wins:
  duplicate                same sequence number seen before (a re-sent message)
  non_positive_price       price <= 0
  non_positive_size        size <= 0
  outside_regular_session  before 09:30 or at/after 16:00 New York time
  price_outlier            more than 5% away from the median price of its minute

Late reports are kept and flagged. Their timestamp is real; they just arrived
out of sequence. Writing each day sorted by (symbol, ts, seq) fixes the order
for everything downstream.

Quotes: duplicate, non_positive_quote, crossed_quote (bid > ask), outside_regular_session.

Partitions are rewritten with Delta replaceWhere, so re-running a day is idempotent.
"""

from datetime import date

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.lake import Lake
from spark_jobs.io import latest_batch, read_delta, table_exists
from spark_jobs.silver_reference import ticker_as_of

SESSION_OPEN_SECONDS = 9 * 3600 + 30 * 60
SESSION_CLOSE_SECONDS = 16 * 3600
OUTLIER_THRESHOLD = 0.05


def new_york_time(df: DataFrame) -> DataFrame:
    local = F.from_utc_timestamp("ts", "America/New_York")
    return df.withColumn("ts_local", local).withColumn(
        "seconds_of_day", F.hour(local) * 3600 + F.minute(local) * 60 + F.second(local)
    )


def outside_session() -> F.Column:
    return (F.col("seconds_of_day") < SESSION_OPEN_SECONDS) | (
        F.col("seconds_of_day") >= SESSION_CLOSE_SECONDS
    )


def duplicate_rank() -> F.Column:
    # Keyed on the sequence number, which is close to unique, so this shuffle is
    # spread evenly even though a few symbols have most of the rows.
    w = Window.partitionBy("symbol", "trade_date", "seq").orderBy("_file")
    return F.row_number().over(w)


def tag_trades(trades: DataFrame) -> DataFrame:
    df = new_york_time(trades).withColumn("_dup", duplicate_rank())
    basic = (
        F.when(F.col("_dup") > 1, "duplicate")
        .when(F.col("price") <= 0, "non_positive_price")
        .when(F.col("size") <= 0, "non_positive_size")
        .when(outside_session(), "outside_regular_session")
    )
    df = df.withColumn("reason_code", basic).withColumn(
        "minute", F.date_trunc("minute", "ts_local")
    )

    # Per-minute median of the rows that passed the basic checks. One row per
    # (symbol, minute), small enough to broadcast back to every trade.
    medians = (
        df.where("reason_code is null")
        .groupBy("symbol", "trade_date", "minute")
        .agg(F.percentile_approx("price", 0.5, 1000).alias("minute_median"))
    )
    df = df.join(F.broadcast(medians), ["symbol", "trade_date", "minute"], "left")
    outlier = F.abs(F.col("price") / F.col("minute_median") - 1) > OUTLIER_THRESHOLD
    df = df.withColumn(
        "reason_code", F.coalesce("reason_code", F.when(outlier, F.lit("price_outlier")))
    )

    # A late report has a timestamp earlier than one already received.
    by_arrival = (
        Window.partitionBy("symbol", "trade_date")
        .orderBy("seq")
        .rowsBetween(Window.unboundedPreceding, -1)
    )
    return df.withColumn(
        "is_late_report", F.coalesce(F.col("ts") < F.max("ts").over(by_arrival), F.lit(False))
    )


def tag_quotes(quotes: DataFrame) -> DataFrame:
    df = new_york_time(quotes).withColumn("_dup", duplicate_rank())
    return df.withColumn(
        "reason_code",
        F.when(F.col("_dup") > 1, "duplicate")
        .when((F.col("bid") <= 0) | (F.col("ask") <= 0), "non_positive_quote")
        .when((F.col("bid_size") <= 0) | (F.col("ask_size") <= 0), "non_positive_quote")
        .when(F.col("bid") > F.col("ask"), "crossed_quote")
        .when(outside_session(), "outside_regular_session"),
    )


def write_days(df: DataFrame, path: str, dates: list[date] | None) -> None:
    """Rewrite only the days being processed; leave other partitions alone."""
    ordered = df.repartition("trade_date").sortWithinPartitions("symbol", "ts", "seq")
    writer = ordered.write.format("delta").mode("overwrite").partitionBy("trade_date")
    if dates and table_exists(df.sparkSession, path):
        days = ", ".join(f"'{d.isoformat()}'" for d in dates)
        writer = writer.option("replaceWhere", f"trade_date in ({days})")
    writer.save(path)


def quality_summary(trades: DataFrame, quotes: DataFrame) -> DataFrame:
    t = trades.groupBy("trade_date", "symbol", "reason_code").agg(
        F.count("*").alias("rows"), F.sum("size").alias("volume")
    )
    q = quotes.groupBy("trade_date", "symbol", "reason_code").agg(
        F.count("*").alias("rows"), F.lit(None).cast("long").alias("volume")
    )
    return t.withColumn("stream", F.lit("trades")).unionByName(
        q.withColumn("stream", F.lit("quotes"))
    )


def run(spark: SparkSession, lake: Lake, dates: list[date] | None = None) -> dict[str, int]:
    trades = read_delta(spark, lake.bronze("ticks_trades"))
    quotes = read_delta(spark, lake.bronze("ticks_quotes"))
    if dates:
        trades = trades.where(F.col("trade_date").isin(dates))
        quotes = quotes.where(F.col("trade_date").isin(dates))
    # If a day was generated twice, only the newest batch counts.
    trades = latest_batch(trades, ["trade_date"])
    quotes = latest_batch(quotes, ["trade_date"])

    ticker_history = read_delta(spark, lake.silver("ticker_history"))
    # Tagged once, read six times (four writes, the summary, the counts). Kept on
    # disk, not in memory: at 100M+ trades an in-memory cache competes with the
    # window sorts for heap, and the job runs out of memory.
    tagged_trades = ticker_as_of(tag_trades(trades), ticker_history, "symbol", "trade_date")
    tagged_quotes = ticker_as_of(tag_quotes(quotes), ticker_history, "symbol", "trade_date")
    tagged_trades = tagged_trades.persist(StorageLevel.DISK_ONLY)
    tagged_quotes = tagged_quotes.persist(StorageLevel.DISK_ONLY)

    trade_cols = [
        "security_id", "symbol", "trade_date", "ts", "seq", "price", "size", "exchange",
        "is_late_report", "_ingested_at",
    ]  # fmt: skip
    quote_cols = [
        "security_id", "symbol", "trade_date", "ts", "seq", "bid", "bid_size", "ask", "ask_size",
        "exchange", "_ingested_at",
    ]  # fmt: skip
    write_days(
        tagged_trades.where("reason_code is null").select(*trade_cols),
        lake.silver("trades_clean"),
        dates,
    )
    write_days(
        tagged_trades.where("reason_code is not null").select(*trade_cols, "reason_code"),
        lake.silver("trades_rejected"),
        dates,
    )
    write_days(
        tagged_quotes.where("reason_code is null").select(*quote_cols),
        lake.silver("quotes_clean"),
        dates,
    )
    write_days(
        tagged_quotes.where("reason_code is not null").select(*quote_cols, "reason_code"),
        lake.silver("quotes_rejected"),
        dates,
    )

    summary = quality_summary(tagged_trades, tagged_quotes)
    writer = summary.write.format("delta").mode("overwrite").partitionBy("trade_date")
    if dates and table_exists(spark, lake.silver("tick_quality")):
        days = ", ".join(f"'{d.isoformat()}'" for d in dates)
        writer = writer.option("replaceWhere", f"trade_date in ({days})")
    writer.save(lake.silver("tick_quality"))

    counts = {
        r["reason_code"] or "clean": r["n"]
        for r in tagged_trades.groupBy("reason_code").agg(F.count("*").alias("n")).collect()
    }
    tagged_trades.unpersist()
    tagged_quotes.unpersist()
    return counts
