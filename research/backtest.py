"""Monthly quintile long-short backtests, with costs, on two universes.

Each month-end I sort the investable names into quintiles on a feature
(oriented as in data.EXPECTED_SIGN), go long the top quintile and short the
bottom one, equal-weighted, and hold until the next month-end. One dollar long
and one dollar short.

Costs: every dollar traded pays COST_BPS. Trades are the change in target
weights from one month to the next; I ignore the drift of weights inside the
month, which slightly understates turnover. The first month pays to build the
whole book.

Survivorship. I run every backtest twice:
  all names        everything that was in the universe on the rebalance date,
                   including names that later went bankrupt or were acquired
  survivors only   the same, minus every name that is delisted by the end of the
                   sample, i.e. what you get by backtesting today's index members
The difference between the two is the survivorship bias for that strategy.

Nothing here is a claim that any of these strategies makes money. On real
data, 400-odd large caps and a 2012-2026 sample give wide confidence intervals.

Outputs (in {PIT_DATA_DIR}/research/):
  backtest_monthly.csv   one row per (feature, universe, month)
  backtest_summary.csv   one row per (feature, universe)

Usage: python -m research.backtest
"""

import numpy as np
import pandas as pd

from research.data import STOCK_FEATURES, connect, monthly_panel, oriented, output_dir

N_BUCKETS = 5
COST_BPS = 10.0
MONTHS_PER_YEAR = 12


def long_short_weights(signal: pd.Series) -> pd.Series:
    """Equal weights: +1/n for the top quintile, -1/n for the bottom one, 0 elsewhere."""
    signal = signal.dropna()
    if len(signal) < N_BUCKETS * 2:
        return pd.Series(dtype=float)
    # rank(method="first") breaks ties so qcut always gets distinct edges.
    bucket = pd.qcut(signal.rank(method="first"), N_BUCKETS, labels=False)
    top, bottom = bucket == N_BUCKETS - 1, bucket == 0
    weights = pd.Series(0.0, index=signal.index)
    weights[top] = 1.0 / top.sum()
    weights[bottom] = -1.0 / bottom.sum()
    return weights[weights != 0]


def run_long_short(
    panel: pd.DataFrame, signal: pd.Series, cost_bps: float = COST_BPS
) -> pd.DataFrame:
    """Monthly gross and net returns and turnover of the quintile long-short portfolio."""
    df = panel[["trade_date", "security_id", "hold_ret"]].assign(signal=signal.to_numpy())
    rows = []
    previous = pd.Series(dtype=float)
    for trade_date, month in df.groupby("trade_date"):
        month = month.set_index("security_id")
        weights = long_short_weights(month["signal"])
        if weights.empty:
            continue
        traded = weights.sub(previous, fill_value=0).abs().sum()
        gross = (weights * month.loc[weights.index, "hold_ret"]).sum()
        rows.append(
            {
                "trade_date": trade_date,
                "gross_ret": gross,
                "net_ret": gross - traded * cost_bps / 1e4,
                # One-way turnover as a share of the two-dollar book.
                "turnover": traded / 4,
                "names_long": int((weights > 0).sum()),
                "names_short": int((weights < 0).sum()),
            }
        )
        previous = weights
    return pd.DataFrame(rows)


def performance(monthly: pd.DataFrame, column: str = "net_ret") -> dict[str, float]:
    r = monthly[column]
    wealth = (1 + r).cumprod()
    drawdown = wealth / wealth.cummax() - 1
    ann_return = r.mean() * MONTHS_PER_YEAR
    ann_vol = r.std() * np.sqrt(MONTHS_PER_YEAR)
    return {
        "months": len(r),
        "ann_return": ann_return,
        "ann_vol": ann_vol,
        "sharpe": ann_return / ann_vol if ann_vol > 0 else np.nan,
        "max_drawdown": drawdown.min(),
        "hit_rate": (r > 0).mean(),
        "avg_turnover": monthly["turnover"].mean(),
        "gross_ann_return": monthly["gross_ret"].mean() * MONTHS_PER_YEAR,
    }


def universes(panel: pd.DataFrame) -> dict[str, pd.DataFrame]:
    return {"all names": panel, "survivors only": panel[~panel["is_delisted"]]}


def run() -> pd.DataFrame:
    with connect() as con:
        panel = monthly_panel(con)
    monthly_frames, summary_rows = [], []
    for feature in STOCK_FEATURES:
        for universe, subset in universes(panel).items():
            monthly = run_long_short(subset, oriented(subset, feature))
            monthly_frames.append(monthly.assign(feature=feature, universe=universe))
            summary_rows.append({"feature": feature, "universe": universe, **performance(monthly)})

    out = output_dir()
    pd.concat(monthly_frames).to_csv(out / "backtest_monthly.csv", index=False)
    summary = pd.DataFrame(summary_rows)
    summary.to_csv(out / "backtest_summary.csv", index=False)
    return summary


def survivorship_gap(summary: pd.DataFrame) -> pd.DataFrame:
    """Survivors-only minus all-names, per feature: how much survivorship flatters each strategy."""
    wide = summary.pivot(index="feature", columns="universe", values=["ann_return", "sharpe"])
    return pd.DataFrame(
        {
            "ann_return": wide["ann_return"]["survivors only"] - wide["ann_return"]["all names"],
            "sharpe": wide["sharpe"]["survivors only"] - wide["sharpe"]["all names"],
        }
    )


def main() -> None:
    summary = run()
    print(f"Net of {COST_BPS:.0f} bps per dollar traded.\n")
    print(summary.round(3).to_string(index=False))
    print("\nSurvivorship gap (survivors only minus all names):")
    print(survivorship_gap(summary).round(3).to_string())


if __name__ == "__main__":
    main()
