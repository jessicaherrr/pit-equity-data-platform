"""Benchmark the two ticks_to_bars implementations on the same clean ticks.

  baseline  window partitioned by symbol; AQE and automatic broadcast joins off
  tuned     window partitioned by (symbol, day, 30-minute bucket), carried
            quotes joined back with a broadcast; AQE on

Each mode runs the full build (quote matching, classification, 1-minute bars,
daily features) and writes to Spark's `noop` sink, which computes everything
and stores nothing, so disk speed does not muddy the comparison. Each mode runs
once to warm up and then RUNS more times; I report the fastest run.

The script also checks that both modes produce the same daily features (to a
relative 1e-9). A faster job that gives different answers is not an optimization.

Skew statistics: the largest window partition in each mode, against the
median. That is the work the slowest task has to do.

Output: a markdown table on stdout (for docs/performance.md) and
{PIT_DATA_DIR}/_benchmarks/ticks_<timestamp>.json.

Usage: python -m spark_jobs.benchmark_ticks [--runs 3]
"""

import argparse
import json
import os
import time
from datetime import UTC, datetime
from typing import Any

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common.lake import Lake
from spark_jobs.io import read_delta
from spark_jobs.session import get_spark
from spark_jobs.ticks_to_bars import BUCKET_SECONDS, _bucket, build

MODE_CONF = {
    "baseline": {
        "spark.sql.adaptive.enabled": "false",
        "spark.sql.autoBroadcastJoinThreshold": "-1",
    },
    "tuned": {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.autoBroadcastJoinThreshold": "32m",
    },
}


def timed_run(spark: SparkSession, lake: Lake, mode: str) -> float:
    for key, value in MODE_CONF[mode].items():
        spark.conf.set(key, value)
    _, daily = build(spark, lake, None, mode)
    started = time.perf_counter()
    daily.write.format("noop").mode("overwrite").save()
    return time.perf_counter() - started


def partition_sizes(spark: SparkSession, lake: Lake) -> dict[str, dict[str, float]]:
    """Rows per window partition (trades + quotes) for each partitioning scheme."""
    rows = (
        read_delta(spark, lake.silver("trades_clean"))
        .select("symbol", "trade_date", "ts")
        .unionByName(
            read_delta(spark, lake.silver("quotes_clean")).select("symbol", "trade_date", "ts")
        )
    )
    rows = rows.withColumn("bucket", _bucket())
    out = {}
    for mode, keys in {"baseline": ["symbol"], "tuned": ["symbol", "trade_date", "bucket"]}.items():
        sizes = rows.groupBy(*keys).count()
        stats = sizes.agg(
            F.count("*").alias("partitions"),
            F.max("count").alias("largest"),
            F.percentile_approx("count", 0.5).alias("median"),
            F.sum("count").alias("rows"),
        ).first()
        out[mode] = {
            "window_partitions": stats["partitions"],
            "largest_partition_rows": stats["largest"],
            "median_partition_rows": stats["median"],
            "largest_over_median": stats["largest"] / stats["median"],
            "largest_share_of_rows": stats["largest"] / stats["rows"],
        }
    return out


def results_match(spark: SparkSession, lake: Lake) -> int:
    """Number of daily-feature rows that differ between the two modes (should be 0).

    The daily table is small (one row per symbol-day), so each mode's result is
    collected and compared in pandas. Floats are compared with a relative
    tolerance: the two modes sum in a different order, which can change the
    last bits of a sum.
    """
    key = ["security_id", "trade_date"]

    def daily(mode: str) -> pd.DataFrame:
        for name, value in MODE_CONF[mode].items():
            spark.conf.set(name, value)
        df = build(spark, lake, None, mode)[1].drop("is_synthetic").toPandas()
        return df.sort_values(key).set_index(key)

    baseline, tuned = daily("baseline"), daily("tuned")
    if not baseline.index.equals(tuned.index):
        return int(baseline.index.symmetric_difference(tuned.index).size)
    numeric = baseline.select_dtypes("number").columns
    same_numbers = np.isclose(
        baseline[numeric].to_numpy(float), tuned[numeric].to_numpy(float), rtol=1e-9, equal_nan=True
    ).all(axis=1)
    other = baseline.columns.difference(numeric)
    same_other = (baseline[other] == tuned[other]).all(axis=1).to_numpy()
    return int((~(same_numbers & same_other)).sum())


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()

    lake = Lake.from_env()
    spark = get_spark("benchmark-ticks")
    try:
        trades = read_delta(spark, lake.silver("trades_clean")).count()
        quotes = read_delta(spark, lake.silver("quotes_clean")).count()
        timings: dict[str, Any] = {}
        for mode in ("baseline", "tuned"):
            timed_run(spark, lake, mode)  # warm-up
            runs = [timed_run(spark, lake, mode) for _ in range(args.runs)]
            timings[mode] = {
                "best_seconds": round(min(runs), 1),
                "runs": [round(r, 1) for r in runs],
            }
        skew = partition_sizes(spark, lake)
        mismatches = results_match(spark, lake)
        report = {
            "measured_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "spark_profile": os.environ.get("SPARK_PROFILE", "small"),
            "cores": os.cpu_count(),
            "spark_version": spark.version,
            "trades": trades,
            "quotes": quotes,
            "bucket_minutes": BUCKET_SECONDS // 60,
            "timings": timings,
            "skew": skew,
            "rows_that_differ_between_modes": mismatches,
        }
    finally:
        spark.stop()

    out = lake.root / "_benchmarks" / f"ticks_{datetime.now(UTC):%Y%m%dT%H%M%SZ}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2))

    profile, cores = report["spark_profile"], report["cores"]
    print(f"{trades:,} trades, {quotes:,} quotes, profile {profile}, {cores} cores\n")
    print("| | baseline | tuned |\n|---|---|---|")
    best = {mode: timings[mode]["best_seconds"] for mode in timings}
    print(f"| best of {args.runs} runs (s) | {best['baseline']} | {best['tuned']} |")
    for key in ("window_partitions", "largest_partition_rows", "median_partition_rows"):
        print(f"| {key.replace('_', ' ')} | {skew['baseline'][key]:,} | {skew['tuned'][key]:,} |")
    for key in ("largest_over_median", "largest_share_of_rows"):
        print(
            f"| {key.replace('_', ' ')} | {skew['baseline'][key]:.2f} | {skew['tuned'][key]:.3f} |"
        )
    print(f"\nrows that differ between modes: {mismatches}")
    print(f"report: {out}")


if __name__ == "__main__":
    main()
