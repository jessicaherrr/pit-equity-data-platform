"""Look-ahead bias, measured: the same research on point-in-time and naive features.

Both feature tables come from one dbt macro (feature_table). The only
difference is the timelines passed in:

  point-in-time  each fundamental number counts from the day it became public
                 (known_date), in the version that was public then
  naive          each number counts from its fiscal period end, in its latest
                 (possibly restated) version; macro series use the final
                 revised value from the observation date on

The naive version is how a backtest looks when it is built from a
fundamentals table keyed by period end, which is the default shape of most
datasets. It is wrong for two reasons: a quarter's numbers are not public
until weeks after the quarter ends, and the numbers that eventually become
public are sometimes not the numbers that were filed first.

For each fundamental feature I compare the monthly rank IC and the net
long-short Sharpe. The gap is look-ahead bias in units a researcher cares
about.

Outputs (in {PIT_DATA_DIR}/research/):
  leakage_summary.csv   one row per (feature, feature table)
  leakage_demo.png      the chart in the README

Usage: python -m research.leakage_demo [--publish docs/img/leakage_demo.png]
"""

import argparse
import shutil
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from research.backtest import performance, run_long_short
from research.data import (
    FUNDAMENTAL_FEATURES,
    NAIVE,
    POINT_IN_TIME,
    connect,
    dataset_label,
    monthly_panel,
    oriented,
    output_dir,
)
from research.factor_ic import rank_ic, summarize

TABLES = {"point-in-time": POINT_IN_TIME, "naive": NAIVE}
HEADLINE_FEATURE = "earnings_change"

# Two series: categorical slots 1 and 2 of the chart palette, plus text inks.
COLORS = {"point-in-time": "#257de0", "naive": "#f47230"}
TEXT, TEXT_MUTED, GRID = "#191919", "#666666", "#e6e6e6"


def compare(panels: dict[str, pd.DataFrame]) -> tuple[pd.DataFrame, dict[str, pd.DataFrame]]:
    rows, headline = [], {}
    for name, panel in panels.items():
        for feature in FUNDAMENTAL_FEATURES:
            signal = oriented(panel, feature)
            ic = summarize(rank_ic(panel, signal))
            monthly = run_long_short(panel, signal)
            bt = performance(monthly)
            rows.append(
                {
                    "feature": feature,
                    "features_table": name,
                    "mean_ic": ic["mean_ic"],
                    "nw_t_stat": ic["nw_t_stat"],
                    "ls_sharpe_net": bt["sharpe"],
                    "ls_ann_return_net": bt["ann_return"],
                    "months": ic["months"],
                }
            )
            if feature == HEADLINE_FEATURE:
                headline[name] = monthly
    return pd.DataFrame(rows), headline


def _style(ax: plt.Axes) -> None:
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(TEXT_MUTED)
    ax.tick_params(colors=TEXT_MUTED, labelsize=9, length=0)
    ax.grid(color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def plot(summary: pd.DataFrame, headline: dict[str, pd.DataFrame], path: Path) -> None:
    fig, (ax_ic, ax_cum) = plt.subplots(
        1, 2, figsize=(11, 4.2), gridspec_kw={"width_ratios": [1, 1.4]}, facecolor="white"
    )

    # Left: mean monthly rank IC per fundamental feature, the two tables side by side.
    ic = summary.pivot(index="feature", columns="features_table", values="mean_ic").loc[
        FUNDAMENTAL_FEATURES[::-1]
    ]
    height = 0.36
    for offset, name in ((height / 2 + 0.02, "point-in-time"), (-height / 2 - 0.02, "naive")):
        positions = [i + offset for i in range(len(ic))]
        ax_ic.barh(positions, ic[name], height=height, color=COLORS[name], label=name)
        for y, value in zip(positions, ic[name], strict=True):
            ax_ic.text(
                value + (0.002 if value >= 0 else -0.002),
                y,
                f"{value:+.3f}",
                va="center",
                ha="left" if value >= 0 else "right",
                fontsize=8,
                color=TEXT,
            )
    ax_ic.set_yticks(range(len(ic)), [f.replace("_", " ") for f in ic.index], color=TEXT)
    ax_ic.axvline(0, color=TEXT_MUTED, linewidth=0.8)
    ax_ic.set_title("Mean monthly rank IC", loc="left", fontsize=11, color=TEXT)
    _style(ax_ic)
    ax_ic.grid(axis="y", visible=False)
    low, high = ax_ic.get_xlim()
    pad = (high - low) * 0.15
    ax_ic.set_xlim(low - pad, high + pad)
    ax_ic.legend(frameon=False, fontsize=9, loc="upper right", labelcolor=TEXT)

    # Right: cumulative net return of the earnings-yield long-short portfolio.
    for name, monthly in headline.items():
        dates = pd.to_datetime(monthly["trade_date"])
        wealth = (1 + monthly["net_ret"]).cumprod() - 1
        ax_cum.plot(dates, wealth * 100, color=COLORS[name], linewidth=2, label=name)
        ax_cum.annotate(
            f"{name} {wealth.iloc[-1] * 100:+.0f}%",
            (dates.iloc[-1], wealth.iloc[-1] * 100),
            xytext=(6, 0),
            textcoords="offset points",
            va="center",
            fontsize=9,
            color=TEXT,
        )
    ax_cum.axhline(0, color=TEXT_MUTED, linewidth=0.8)
    ax_cum.set_title(
        f"{HEADLINE_FEATURE.replace('_', ' ')} quintile long-short, cumulative net return (%)",
        loc="left",
        fontsize=11,
        color=TEXT,
    )
    _style(ax_cum)
    ax_cum.margins(x=0.02)
    right = ax_cum.get_xlim()[1]
    ax_cum.set_xlim(right=right + (right - ax_cum.get_xlim()[0]) * 0.14)
    ax_cum.legend(frameon=False, fontsize=9, loc="upper left", labelcolor=TEXT)

    fig.suptitle(
        "Same features, same SQL: the only difference is when each number counts as known",
        x=0.01,
        ha="left",
        fontsize=12.5,
        color=TEXT,
        fontweight="bold",
    )
    fig.text(0.01, 0.005, dataset_label(), fontsize=9, color=TEXT_MUTED)
    fig.tight_layout(rect=(0, 0.03, 1, 0.95))
    fig.savefig(path, dpi=160)
    plt.close(fig)


def exposure(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    return con.execute("select * from dq_lookahead_exposure order by feature_input").df()


def run(publish: Path | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    with connect() as con:
        panels = {name: monthly_panel(con, table) for name, table in TABLES.items()}
        leaked = exposure(con)
    summary, headline = compare(panels)

    out = output_dir()
    summary.to_csv(out / "leakage_summary.csv", index=False)
    chart = out / "leakage_demo.png"
    plot(summary, headline, chart)
    if publish:
        shutil.copy(chart, publish)
    return summary, leaked


def main() -> None:
    parser = argparse.ArgumentParser(description="PIT vs naive features")
    parser.add_argument("--publish", type=Path, help="also copy the chart here")
    args = parser.parse_args()
    summary, leaked = run(args.publish)

    print(dataset_label())
    print("\nShare of naive feature rows that used a value not yet public:")
    print(leaked.round(3).to_string(index=False))
    print()
    wide = summary.pivot(
        index="feature", columns="features_table", values=["mean_ic", "ls_sharpe_net"]
    )
    print(wide.round(3).to_string())
    print(f"\nchart: {output_dir() / 'leakage_demo.png'}")


if __name__ == "__main__":
    main()
