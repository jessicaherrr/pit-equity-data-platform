"""Run Spark jobs in dependency order inside one Spark session.

Usage:
  python -m spark_jobs.run bronze
  python -m spark_jobs.run silver
  python -m spark_jobs.run all
  python -m spark_jobs.run ticks --dates 2024-12-30,2024-12-31
"""

import argparse
import json
import logging
import time
from collections.abc import Callable
from datetime import date
from typing import Any

from pyspark.sql import SparkSession

from common.lake import Lake
from spark_jobs import (
    bronze_fred,
    bronze_sec,
    bronze_ticks,
    bronze_tiingo,
    edgar_facts_flatten,
    edgar_fundamentals_pit,
    prices_adjust,
    silver_macro,
    silver_reference,
    ticks_clean,
    ticks_to_bars,
)
from spark_jobs.session import get_spark

log = logging.getLogger(__name__)

Job = Callable[..., dict[str, Any]]

BRONZE: list[tuple[str, Job]] = [
    ("bronze_sec", bronze_sec.run),
    ("bronze_fred", bronze_fred.run),
    ("bronze_tiingo", bronze_tiingo.run),
    ("bronze_ticks", bronze_ticks.run),
]
SILVER: list[tuple[str, Job]] = [
    ("silver_reference", silver_reference.run),
    ("prices_adjust", prices_adjust.run),
    ("edgar_facts_flatten", edgar_facts_flatten.run),
    ("edgar_fundamentals_pit", edgar_fundamentals_pit.run),
    ("silver_macro", silver_macro.run),
    ("ticks_clean", ticks_clean.run),
    ("ticks_to_bars", ticks_to_bars.run),
]
TICKS: list[tuple[str, Job]] = [
    ("bronze_ticks", bronze_ticks.run),
    ("ticks_clean", ticks_clean.run),
    ("ticks_to_bars", ticks_to_bars.run),
]


def run_jobs(spark: SparkSession, lake: Lake, jobs: list[tuple[str, Job]], **kwargs: Any) -> dict:
    results = {}
    for name, job in jobs:
        started = time.perf_counter()
        accepts_dates = "dates" in job.__code__.co_varnames
        metrics = job(spark, lake, **kwargs) if accepts_dates else job(spark, lake)
        results[name] = {"seconds": round(time.perf_counter() - started, 1), **(metrics or {})}
        log.info("%s: %s", name, results[name])
    return results


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("stage", choices=["bronze", "silver", "all", "ticks"])
    parser.add_argument("--dates", help="comma-separated trade dates for the tick jobs")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    dates = [date.fromisoformat(d) for d in args.dates.split(",")] if args.dates else None

    jobs = {"bronze": BRONZE, "silver": SILVER, "all": BRONZE + SILVER, "ticks": TICKS}[args.stage]
    spark = get_spark(f"pit-{args.stage}")
    try:
        results = run_jobs(spark, Lake.from_env(), jobs, dates=dates)
    finally:
        spark.stop()
    print(json.dumps(results, indent=2, default=str))


if __name__ == "__main__":
    main()
