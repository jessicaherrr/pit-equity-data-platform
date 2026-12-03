"""Dagster definitions: the whole platform as one asset graph.

raw       ingestion clients write files to the raw zone
bronze    Spark: raw files -> Delta, incremental by file
silver    Spark: cleaned, conformed, point-in-time Delta tables
gold      dbt models on DuckDB (dagster-dbt; dbt tests become asset checks)
research  factor ICs, backtests, the ML walk-forward and the leakage demo

The synthetic tick chain is partitioned by weekday. A partition is one trading
day and every step in the chain rewrites only that day, so a backfill of one
week reruns five partitions and leaves the rest alone. Everything else is
unpartitioned: EDGAR, ALFRED and Tiingo deliver full histories, not daily
increments, and the bronze loads already skip files they have seen.

Everything runs in one process (in_process_executor) so the Spark steps share
one JVM instead of paying ~10 seconds of Spark startup per asset.
"""

import os
from collections.abc import Callable, Iterator
from datetime import date
from typing import Any

import dagster as dg
import pandas as pd
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from common.lake import Lake
from common.settings import REPO_ROOT, data_dir, load_config
from common.universe import load_universe
from ingestion import edgar, fred, tick_generator, tiingo
from research import backtest, factor_ic, leakage_demo, ml_model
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

# dbt reads PIT_DATA_DIR in its source paths and runs from the dbt folder, so a
# relative value from .env would point at the wrong place.
os.environ["PIT_DATA_DIR"] = str(data_dir())

tick_days = dg.TimeWindowPartitionsDefinition(
    cron_schedule="0 0 * * 1-5",
    fmt="%Y-%m-%d",
    start=load_config("sources")["synthetic_ticks"]["partitions_start"],
    timezone="America/New_York",
)


def _dates(context: dg.AssetExecutionContext) -> dict[str, list[date]]:
    if context.has_partition_key:
        return {"dates": [date.fromisoformat(context.partition_key)]}
    return {}


# --- raw ----------------------------------------------------------------------


@dg.asset(key=["raw", "sec"], group_name="raw", kinds={"python"})
def raw_sec() -> None:
    """SEC EDGAR: company tickers, submissions per CIK, and the companyfacts.zip bulk file."""
    edgar.run()


@dg.asset(key=["raw", "fred"], group_name="raw", kinds={"python"})
def raw_fred() -> None:
    """ALFRED observations with every vintage, plus series metadata."""
    fred.run()


@dg.asset(key=["raw", "tiingo"], group_name="raw", kinds={"python"})
def raw_tiingo() -> None:
    """Tiingo supported-tickers list and daily prices.

    Stops cleanly when the free tier's hourly budget is used up; materializing
    again continues where it stopped.
    """
    tiingo.run(wait=False)


@dg.asset(
    key=["raw", "synthetic_ticks"],
    deps=[raw_tiingo],
    group_name="raw",
    kinds={"python"},
    partitions_def=tick_days,
)
def raw_synthetic_ticks(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """SYNTHETIC trades and quotes for one day, anchored to that day's real daily bars."""
    day = date.fromisoformat(context.partition_key)
    lake = Lake.from_env()
    symbols = load_universe().tick_symbols
    bars = tick_generator.load_daily_bars(lake, symbols)
    if any(day not in by_day for by_day in bars.values()):
        # Market holiday, or prices not downloaded that far yet. The downstream
        # steps then find no files for the day and write nothing.
        context.log.warning("%s: no daily bar for every tick symbol, nothing generated", day)
        return dg.MaterializeResult(metadata={"generated": False})
    scale = os.environ.get("TICK_SCALE", "small")
    manifest = tick_generator.generate(
        lake, scale, seed=7, skew_exponent=1.2, dates=[day], end=None
    )
    return dg.MaterializeResult(metadata={"generated": True, "manifest": str(manifest)})


# --- Spark: bronze and silver ----------------------------------------------------


def spark_asset(
    job: Callable[..., dict[str, Any]],
    layer: str,
    tables: list[str],
    deps: list[list[str]],
    partitions_def: dg.PartitionsDefinition | None = None,
) -> dg.AssetsDefinition:
    """One Spark job as one Dagster step that materializes every Delta table it writes."""
    specs = [
        dg.AssetSpec([layer, t], deps=deps, group_name=layer, kinds={"spark", "delta"})
        for t in tables
    ]

    @dg.multi_asset(name=job.__module__.split(".")[-1], specs=specs, partitions_def=partitions_def)
    def _asset(context: dg.AssetExecutionContext) -> Iterator[dg.MaterializeResult]:
        metrics = job(
            get_spark(f"dagster-{context.op_def.name}"), Lake.from_env(), **_dates(context)
        )
        metadata = {k: v for k, v in metrics.items() if isinstance(v, int | float | str)}
        for spec in specs:
            yield dg.MaterializeResult(asset_key=spec.key, metadata=metadata)

    return _asset


bronze_assets = [
    spark_asset(
        bronze_sec.run,
        "bronze",
        ["sec_companyfacts", "sec_filings", "sec_companies", "sec_company_tickers"],
        [["raw", "sec"]],
    ),
    spark_asset(bronze_fred.run, "bronze", ["fred_observations", "fred_series"], [["raw", "fred"]]),
    spark_asset(
        bronze_tiingo.run,
        "bronze",
        ["tiingo_prices", "tiingo_supported_tickers"],
        [["raw", "tiingo"]],
    ),
    spark_asset(
        bronze_ticks.run,
        "bronze",
        ["ticks_trades", "ticks_quotes"],
        [["raw", "synthetic_ticks"]],
        tick_days,
    ),
]

silver_assets = [
    spark_asset(
        silver_reference.run,
        "silver",
        ["security_master", "ticker_history", "security_cik_history"],
        [
            ["bronze", "sec_company_tickers"],
            ["bronze", "sec_companies"],
            ["bronze", "tiingo_supported_tickers"],
        ],
    ),
    spark_asset(
        prices_adjust.run,
        "silver",
        ["prices_daily", "corporate_actions"],
        [["bronze", "tiingo_prices"], ["silver", "security_master"]],
    ),
    spark_asset(
        edgar_facts_flatten.run, "silver", ["edgar_facts"], [["bronze", "sec_companyfacts"]]
    ),
    spark_asset(
        edgar_fundamentals_pit.run,
        "silver",
        ["fundamentals_pit"],
        [["silver", "edgar_facts"], ["silver", "security_cik_history"], ["bronze", "sec_filings"]],
    ),
    spark_asset(
        silver_macro.run,
        "silver",
        ["macro_vintages"],
        [["bronze", "fred_observations"], ["bronze", "fred_series"]],
    ),
    spark_asset(
        ticks_clean.run,
        "silver",
        ["trades_clean", "trades_rejected", "quotes_clean", "quotes_rejected", "tick_quality"],
        [["bronze", "ticks_trades"], ["bronze", "ticks_quotes"], ["silver", "ticker_history"]],
        tick_days,
    ),
    spark_asset(
        ticks_to_bars.run,
        "silver",
        ["bars_1min", "microstructure_daily"],
        [["silver", "trades_clean"], ["silver", "quotes_clean"], ["silver", "trades_rejected"]],
        tick_days,
    ),
]


# --- dbt: gold -------------------------------------------------------------------

dbt_project = DbtProject(project_dir=REPO_ROOT / "dbt", profiles_dir=REPO_ROOT / "dbt")
# Under `dagster dev` this runs `dbt parse` so the manifest is always current.
# Elsewhere (CI, tests) the manifest must exist: `dbt parse` first.
dbt_project.prepare_if_dev()


class GoldTranslator(DagsterDbtTranslator):
    """Groups dbt models by their folder (staging, marts, research, ...).

    Sources keep the default key [source, table], which is exactly the key of
    the Spark asset that writes the silver table, so the graph connects.
    """

    def get_asset_spec(
        self, manifest: dict[str, Any], unique_id: str, project: DbtProject | None
    ) -> dg.AssetSpec:
        spec = super().get_asset_spec(manifest, unique_id, project)
        node = manifest["nodes"].get(unique_id)
        if node and node["resource_type"] in ("model", "seed", "snapshot"):
            return spec.replace_attributes(group_name=f"gold_{node['fqn'][1]}")
        return spec


@dbt_assets(manifest=dbt_project.manifest_path, dagster_dbt_translator=GoldTranslator())
def gold_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
    # DuckDB creates the database file but not its folder.
    Lake.from_env().warehouse.parent.mkdir(parents=True, exist_ok=True)
    yield from dbt.cli(["build"], context=context).stream()


# --- research ------------------------------------------------------------------

RESEARCH_INPUTS = [["research_features_daily"], ["research_labels_daily"], ["dim_security"]]


def _table(df: pd.DataFrame | pd.Series) -> dg.MetadataValue:
    return dg.MetadataValue.md(f"```\n{df.round(3).to_string()}\n```")


@dg.asset(deps=RESEARCH_INPUTS, group_name="research", kinds={"python"})
def factor_ic_summary() -> dg.MaterializeResult:
    """Monthly rank IC per feature, with Newey-West t-stats."""
    return dg.MaterializeResult(metadata={"summary": _table(factor_ic.run())})


@dg.asset(deps=RESEARCH_INPUTS, group_name="research", kinds={"python"})
def backtest_summary() -> dg.MaterializeResult:
    """Quintile long-short per feature, net of costs, with and without delisted names."""
    summary = backtest.run()
    return dg.MaterializeResult(
        metadata={
            "summary": _table(summary.set_index(["feature", "universe"])),
            "survivorship_gap": _table(backtest.survivorship_gap(summary)),
        }
    )


@dg.asset(deps=RESEARCH_INPUTS, group_name="research", kinds={"python", "lightgbm"})
def ml_walk_forward() -> dg.MaterializeResult:
    """LightGBM vs a linear baseline, walk-forward with purge and embargo."""
    summary, importance = ml_model.run()
    return dg.MaterializeResult(
        metadata={"summary": _table(summary.set_index("model")), "importance": _table(importance)}
    )


@dg.asset(
    deps=[*RESEARCH_INPUTS, ["research_features_naive_daily"], ["dq_lookahead_exposure"]],
    group_name="research",
    kinds={"python"},
)
def leakage_demo_chart() -> dg.MaterializeResult:
    """Point-in-time vs naive features: the README chart."""
    summary, leaked = leakage_demo.run()
    return dg.MaterializeResult(
        metadata={
            "summary": _table(summary.set_index(["feature", "features_table"])),
            "lookahead_exposure": _table(leaked.set_index("feature_input")),
        }
    )


research_assets = [factor_ic_summary, backtest_summary, ml_walk_forward, leakage_demo_chart]


# --- jobs, schedules, definitions ---------------------------------------------------

tick_assets = [a for a in [raw_synthetic_ticks, *bronze_assets, *silver_assets] if a.partitions_def]

daily_ticks_job = dg.define_asset_job(
    "synthetic_ticks_daily",
    selection=dg.AssetSelection.assets(*tick_assets),
    partitions_def=tick_days,
    description="Generate, load, clean and bar one day of SYNTHETIC ticks. Run as a backfill.",
)

refresh_job = dg.define_asset_job(
    "refresh_everything_else",
    selection=dg.AssetSelection.all() - dg.AssetSelection.assets(*tick_assets),
    description="Ingest EDGAR, ALFRED and Tiingo, rebuild bronze and silver, dbt build, research.",
)

# EDGAR's bulk zip and the ALFRED pulls are cached for 7 days, so weekly is the
# natural cadence. Saturday morning, after Friday's filings and prices are out.
weekly_refresh = dg.ScheduleDefinition(
    job=refresh_job,
    cron_schedule="0 6 * * 6",
    execution_timezone="America/New_York",
)

defs = dg.Definitions(
    assets=[
        raw_sec,
        raw_fred,
        raw_tiingo,
        raw_synthetic_ticks,
        *bronze_assets,
        *silver_assets,
        gold_dbt,
        *research_assets,
    ],
    jobs=[daily_ticks_job, refresh_job],
    schedules=[weekly_refresh],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
    executor=dg.in_process_executor,
)
