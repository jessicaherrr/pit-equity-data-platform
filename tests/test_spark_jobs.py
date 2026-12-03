"""Spark transforms on hand-made rows with known answers.

One local Spark session for the module (about 10 seconds to start).
"""

from collections.abc import Iterator
from datetime import date, datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.edgar_fundamentals_pit import number_versions, with_known_date
from spark_jobs.io import latest_batch
from spark_jobs.prices_adjust import adjust
from spark_jobs.session import get_spark
from spark_jobs.ticks_clean import tag_trades
from spark_jobs.ticks_to_bars import classify, prevailing_quote

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = get_spark("pytest", profile="ci")
    yield session
    session.stop()


def test_backward_adjustment_for_a_split_and_a_dividend(spark: SparkSession) -> None:
    # Day 2: 2-for-1 split. Day 3: $1 dividend. Prices are raw (unadjusted).
    rows = [
        ("S1", date(2024, 1, 2), 200.0, 0.0, 1.0, 100.0),
        ("S1", date(2024, 1, 3), 101.0, 0.0, 2.0, 100.0),
        ("S1", date(2024, 1, 4), 100.0, 1.0, 1.0, 100.0),
        ("S1", date(2024, 1, 5), 102.0, 0.0, 1.0, 102.0),
    ]
    prices = spark.createDataFrame(
        rows,
        "security_id string, date date, close double, div_cash double, split_factor double, "
        "vendor_adj_close double",
    ).withColumns({"open": F.col("close"), "high": F.col("close"), "low": F.col("close")})
    out = {r["date"].day: r for r in adjust(prices).collect()}

    dividend_factor = 1 - 1.0 / 101.0
    assert out[5]["adj_factor"] == pytest.approx(1.0)
    assert out[4]["adj_factor"] == pytest.approx(1.0)
    assert out[3]["adj_factor"] == pytest.approx(dividend_factor)
    assert out[2]["adj_factor"] == pytest.approx(dividend_factor / 2)
    # The split day's return is the real return (101 vs 100 post-split), not -50%.
    assert out[3]["ret_1d"] == pytest.approx(0.01)
    # The dividend day's return includes the dividend: (100 + 1) / 101 - 1 = 0.
    assert out[4]["ret_1d"] == pytest.approx(0.0, abs=1e-12)
    assert out[5]["cum_split_factor"] == pytest.approx(2.0)


def test_known_date_depends_on_acceptance_time(spark: SparkSession) -> None:
    facts = spark.createDataFrame(
        [("A1", date(2024, 2, 1)), ("A2", date(2024, 2, 1)), ("A3", date(2024, 2, 1))],
        "accession string, filed_date date",
    )
    filings = spark.createDataFrame(
        [
            # EDGAR writes Eastern wall-clock time with a misleading Z.
            ("A1", "2024-02-01T15:59:00.000Z", datetime(2024, 2, 2)),
            ("A2", "2024-02-01T16:01:00.000Z", datetime(2024, 2, 2)),
        ],
        "accession_number string, acceptance_datetime string, _ingested_at timestamp",
    )
    out = {r["accession"]: r for r in with_known_date(facts, filings).collect()}
    assert out["A1"]["known_date"] == date(2024, 2, 1)  # before the close: usable that day
    assert out["A2"]["known_date"] == date(2024, 2, 2)  # after the close: the next day
    assert out["A3"]["known_date"] == date(2024, 2, 2)  # no acceptance time: filed_date + 1
    assert out["A3"]["known_date_source"] == "filed_date_plus_1"
    assert out["A1"]["accepted_at"] == datetime(2024, 2, 1, 20, 59)  # stored in UTC


def test_restatements_are_flagged_and_rounding_is_not(spark: SparkSession) -> None:
    key = ("S1", "net_income", "annual", date(2019, 1, 1), date(2019, 12, 31))
    rows = [
        (*key, 1_000_000.0, date(2020, 2, 27), "A1"),
        (*key, 1_000_050.0, date(2020, 5, 1), "A2"),  # within tolerance: same number
        (*key, 800_000.0, date(2020, 6, 16), "A3"),  # the 10-K/A
    ]
    facts = spark.createDataFrame(
        rows,
        "security_id string, metric string, period_type string, period_start date, "
        "period_end date, value double, known_date date, accession string",
    ).withColumn("accepted_at", F.lit(None).cast("timestamp"))
    out = number_versions(facts).orderBy("version_number").collect()
    assert [r["version_number"] for r in out] == [1, 2, 3]
    assert [r["is_restatement"] for r in out] == [False, False, True]
    assert out[2]["prior_value"] == 1_000_050.0


def test_latest_batch(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [("X", 1, "2025-01-02"), ("X", 2, "2025-01-03"), ("Y", 3, "2025-01-02")],
        "k string, v int, _ingested_at string",
    ).withColumn("_ingested_at", F.to_timestamp("_ingested_at"))
    assert sorted(r["v"] for r in latest_batch(df, ["k"]).collect()) == [2, 3]
    assert [r["v"] for r in latest_batch(df, []).collect()] == [2]


def ts(hhmmss: str) -> datetime:
    # 2024-06-03 in New York is UTC-4.
    h, m, s = (int(x) for x in hhmmss.split(":"))
    return datetime(2024, 6, 3, h + 4, m, s)


def test_trade_reason_codes(spark: SparkSession) -> None:
    day = date(2024, 6, 3)
    rows = [
        ("AAA", day, ts("10:00:00"), 1, 100.0, 100, "f1"),
        ("AAA", day, ts("10:00:01"), 2, 100.1, 100, "f1"),
        ("AAA", day, ts("10:00:01"), 2, 100.1, 100, "f2"),  # same seq again
        ("AAA", day, ts("10:00:02"), 3, 0.0, 100, "f1"),
        ("AAA", day, ts("10:00:03"), 4, 100.0, 0, "f1"),
        ("AAA", day, ts("08:00:00"), 5, 100.0, 100, "f1"),
        ("AAA", day, ts("10:00:04"), 6, 130.0, 100, "f1"),  # fat finger
        ("AAA", day, ts("09:59:59"), 7, 100.0, 100, "f1"),  # arrives after 10:00:04
    ]
    trades = spark.createDataFrame(
        rows,
        "symbol string, trade_date date, ts timestamp, seq long, price double, size long, "
        "_file string",
    )
    out = {(r["seq"], r["_file"]): r for r in tag_trades(trades).collect()}
    assert out[(1, "f1")]["reason_code"] is None
    assert out[(2, "f2")]["reason_code"] == "duplicate"
    assert out[(3, "f1")]["reason_code"] == "non_positive_price"
    assert out[(4, "f1")]["reason_code"] == "non_positive_size"
    assert out[(5, "f1")]["reason_code"] == "outside_regular_session"
    assert out[(6, "f1")]["reason_code"] == "price_outlier"
    assert out[(7, "f1")]["reason_code"] is None
    assert out[(7, "f1")]["is_late_report"] is True


def test_tuned_quote_matching_equals_baseline(spark: SparkSession) -> None:
    """Salting by 30-minute bucket must not change any trade's prevailing quote."""
    day = date(2024, 6, 3)
    quotes = spark.createDataFrame(
        [
            ("AAA", day, ts("09:30:00"), 1, 99.9, 100.0),
            ("AAA", day, ts("09:59:50"), 3, 100.0, 100.1),
            # Next quote is in the 10:30 bucket, so trades in the 10:00 bucket
            # have no quote inside their own bucket and need the carried one.
            ("AAA", day, ts("10:31:00"), 6, 100.2, 100.3),
        ],
        "symbol string, trade_date date, ts timestamp, seq long, bid double, ask double",
    )
    trades = spark.createDataFrame(
        [
            ("S1", "AAA", day, ts("09:45:00"), 2, 100.0, 100),
            ("S1", "AAA", day, ts("10:05:00"), 4, 100.1, 100),
            ("S1", "AAA", day, ts("10:10:00"), 5, 100.05, 100),
            ("S1", "AAA", day, ts("10:31:00"), 7, 100.2, 100),
            # First trade of the 11:00 bucket, at the carried mid: the tick test
            # needs the previous trade, which is in an earlier bucket.
            ("S1", "AAA", day, ts("11:00:05"), 8, 100.25, 100),
        ],
        "security_id string, symbol string, trade_date date, ts timestamp, seq long, "
        "price double, size long",
    )
    quotes = quotes.withColumn("security_id", F.lit("S1"))

    def result(mode: str) -> list[tuple]:
        df = classify(prevailing_quote(trades, quotes, mode))
        return sorted((r["seq"], r["bid"], r["ask"], r["side"]) for r in df.collect())

    baseline = result("baseline")
    assert baseline == result("tuned")
    assert baseline == [
        (2, 99.9, 100.0, 1),  # at the ask: buy
        (4, 100.0, 100.1, 1),  # carried quote from the previous bucket
        (5, 100.0, 100.1, -1),  # at the mid, price fell: tick test says sell
        (7, 100.2, 100.3, -1),  # quote with the same timestamp counts; at the bid: sell
        (8, 100.2, 100.3, 1),  # at the mid, up from 100.2: buy
    ]
