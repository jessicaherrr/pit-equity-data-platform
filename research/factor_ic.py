"""Monthly rank information coefficients (IC) per feature.

For every month-end and feature: the Spearman correlation across securities
between the (oriented) feature and the next 21 trading days' return. The mean
IC over months says how well the feature ranked stocks; the t-stat says whether
that mean is distinguishable from zero.

Two t-stats. The plain one assumes the monthly ICs are independent. 21-day
labels sampled monthly overlap by a day or two at most, so that is nearly true,
but factor ICs are also autocorrelated through slow-moving regimes. The
Newey-West t-stat (3 lags) corrects for that and is the one I quote.

Outputs (in {PIT_DATA_DIR}/research/):
  factor_ic_monthly.csv   one row per (month, feature)
  factor_ic_summary.csv   one row per feature

Usage: python -m research.factor_ic
"""

import numpy as np
import pandas as pd
import statsmodels.api as sm

from research.data import STOCK_FEATURES, connect, monthly_panel, oriented, output_dir

# A rank correlation over fewer names than this is mostly noise.
MIN_NAMES = 20
NEWEY_WEST_LAGS = 3


def rank_ic(panel: pd.DataFrame, signal: pd.Series, label: str = "fwd_ret_21d") -> pd.Series:
    """Spearman correlation per trade_date, indexed by trade_date."""
    df = pd.DataFrame({"trade_date": panel["trade_date"], "signal": signal, "label": panel[label]})
    df = df.dropna()
    counts = df.groupby("trade_date").size()
    df = df[df["trade_date"].isin(counts[counts >= MIN_NAMES].index)]
    ranked = df.groupby("trade_date")[["signal", "label"]].rank()
    # Spearman is the Pearson correlation of the ranks.
    return ranked["signal"].groupby(df["trade_date"]).corr(ranked["label"]).rename("ic")


def summarize(ic: pd.Series) -> dict[str, float]:
    ic = ic.dropna()
    n = len(ic)
    if n < 2:
        return dict.fromkeys(
            ["mean_ic", "ic_std", "t_stat", "nw_t_stat", "share_positive"], np.nan
        ) | {"months": n}
    ols = sm.OLS(ic.to_numpy(), np.ones(n)).fit(
        cov_type="HAC", cov_kwds={"maxlags": NEWEY_WEST_LAGS}
    )
    return {
        "months": n,
        "mean_ic": ic.mean(),
        "ic_std": ic.std(),
        "t_stat": ic.mean() / (ic.std() / np.sqrt(n)),
        "nw_t_stat": float(ols.tvalues[0]),
        "share_positive": (ic > 0).mean(),
    }


def ic_by_feature(panel: pd.DataFrame, features: list[str]) -> tuple[pd.DataFrame, pd.DataFrame]:
    monthly = pd.DataFrame({f: rank_ic(panel, oriented(panel, f)) for f in features})
    summary = pd.DataFrame({f: summarize(monthly[f]) for f in features}).T
    summary.index.name = "feature"
    return monthly, summary


def run() -> pd.DataFrame:
    with connect() as con:
        panel = monthly_panel(con)
    monthly, summary = ic_by_feature(panel, STOCK_FEATURES)
    out = output_dir()
    monthly.stack().rename("ic").reset_index().rename(columns={"level_1": "feature"}).to_csv(
        out / "factor_ic_monthly.csv", index=False
    )
    summary.to_csv(out / "factor_ic_summary.csv")
    return summary


def main() -> None:
    print(run().round(3).to_string())


if __name__ == "__main__":
    main()
