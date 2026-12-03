"""Walk-forward LightGBM against a linear baseline, with purging and an embargo.

Question: does a non-linear model get more out of the same point-in-time
features than a linear one, out of sample?

Inputs, per month-end: the seven stock features as cross-sectional ranks
scaled to [-0.5, 0.5] (missing = 0, the middle), plus the three macro features
as they were known on that date. Ranking removes outliers and makes every
month look alike to the model; macro features are the same for every stock on
a date, so they can only matter through interactions, which is the point of
giving them to a tree model.
Target: the cross-sectional rank of fwd_ret_21d, scaled the same way.

Walk-forward. Expanding window, retrained once a year. To test year Y, the
model trains on rows with trading_day_index <= start(Y) - PURGE_DAYS - EMBARGO_DAYS:
  purge    a training label is a 21-trading-day forward return, so the last
           21 days of training rows have labels that overlap the test period.
           They are dropped.
  embargo  5 more days on top. In a walk-forward split training data is always
           before test data, so this is only a margin for serially
           correlated features; it matters more in k-fold CV, where training
           data also comes after the test fold.

Evaluation: monthly rank IC of the predictions, and the quintile long-short
backtest from research.backtest run on the predictions.

Outputs (in {PIT_DATA_DIR}/research/):
  ml_predictions.csv          out-of-sample predictions, both models
  ml_summary.csv              IC and backtest statistics per model
  ml_feature_importance.csv   LightGBM gain per feature, averaged over refits

Usage: python -m research.ml_model
"""

import logging

import lightgbm as lgb
import numpy as np
import pandas as pd
import statsmodels.api as sm

from research.backtest import performance, run_long_short
from research.data import (
    MACRO_FEATURES,
    STOCK_FEATURES,
    connect,
    monthly_panel,
    oriented,
    output_dir,
)
from research.factor_ic import rank_ic, summarize

log = logging.getLogger(__name__)

PURGE_DAYS = 21
EMBARGO_DAYS = 5
MIN_TRAIN_YEARS = 3
# Small, heavily regularized trees: monthly cross-sections of a few hundred
# names are a low signal-to-noise problem and deep trees just memorize noise.
LGBM_ROUNDS = 300
LGBM_PARAMS = {
    "objective": "regression",
    "learning_rate": 0.03,
    "num_leaves": 15,
    "min_data_in_leaf": 100,
    "bagging_fraction": 0.8,
    "bagging_freq": 1,
    "feature_fraction": 0.8,
    "seed": 7,
    "deterministic": True,
    "verbose": -1,
}


def cross_sectional_rank(values: pd.Series, dates: pd.Series) -> pd.Series:
    """Rank within each date, scaled to [-0.5, 0.5]; missing values sit at 0."""
    pct = values.groupby(dates).rank(pct=True)
    return (pct - 0.5).fillna(0.0)


def model_inputs(panel: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series]:
    X = pd.DataFrame(
        {f: cross_sectional_rank(oriented(panel, f), panel["trade_date"]) for f in STOCK_FEATURES}
    )
    for f in MACRO_FEATURES:
        X[f] = panel[f]
    y = panel["fwd_ret_21d"].groupby(panel["trade_date"]).rank(pct=True) - 0.5
    return X, y


def walk_forward_splits(panel: pd.DataFrame) -> list[tuple[int, np.ndarray, np.ndarray]]:
    """(test year, train mask, test mask) for each year after the first MIN_TRAIN_YEARS."""
    years = panel["trade_date"].dt.year
    splits = []
    for year in sorted(years.unique())[MIN_TRAIN_YEARS:]:
        test = (years == year).to_numpy()
        test_start = panel.loc[test, "trading_day_index"].min()
        train = (panel["trading_day_index"] <= test_start - PURGE_DAYS - EMBARGO_DAYS).to_numpy()
        splits.append((year, train, test))
    return splits


def fit_predict(
    X: pd.DataFrame, y: pd.Series, train: np.ndarray, test: np.ndarray
) -> tuple[np.ndarray, np.ndarray, pd.Series]:
    fit_rows = train & y.notna().to_numpy()
    booster = lgb.train(LGBM_PARAMS, lgb.Dataset(X[fit_rows], y[fit_rows]), LGBM_ROUNDS)
    # Linear baseline. Macro columns are constant within a date, so they shift
    # every prediction on that date equally and cannot change its ranking;
    # filling their gaps with 0 is harmless.
    X_lin = sm.add_constant(X.fillna(0.0))
    ols = sm.OLS(y[fit_rows], X_lin[fit_rows]).fit()
    importance = pd.Series(booster.feature_importance(importance_type="gain"), index=X.columns)
    return booster.predict(X[test]), ols.predict(X_lin[test]).to_numpy(), importance


def run() -> tuple[pd.DataFrame, pd.Series]:
    with connect() as con:
        panel = monthly_panel(con)
    panel["trade_date"] = pd.to_datetime(panel["trade_date"])
    X, y = model_inputs(panel)

    predictions = []
    importances = []
    for year, train, test in walk_forward_splits(panel):
        lgbm_pred, linear_pred, importance = fit_predict(X, y, train, test)
        fold = panel.loc[test, ["security_id", "trade_date"]].copy()
        fold["lightgbm"] = lgbm_pred
        fold["linear"] = linear_pred
        predictions.append(fold)
        importances.append(importance.rename(year))
        log.info(
            "%d: trained on %s rows, predicted %s", year, f"{train.sum():,}", f"{test.sum():,}"
        )

    pred = pd.concat(predictions)
    test_panel = panel.loc[pred.index]
    rows = []
    for model in ("lightgbm", "linear"):
        ic = summarize(rank_ic(test_panel, pred[model]))
        bt = performance(run_long_short(test_panel, pred[model]))
        rows.append(
            {
                "model": model,
                "mean_ic": ic["mean_ic"],
                "nw_t_stat": ic["nw_t_stat"],
                "months": ic["months"],
                "ls_sharpe_net": bt["sharpe"],
                "ls_ann_return_net": bt["ann_return"],
                "ls_max_drawdown": bt["max_drawdown"],
                "ls_avg_turnover": bt["avg_turnover"],
            }
        )
    summary = pd.DataFrame(rows)
    importance = pd.concat(importances, axis=1).mean(axis=1).sort_values(ascending=False)

    out = output_dir()
    pred.to_csv(out / "ml_predictions.csv", index=False)
    summary.to_csv(out / "ml_summary.csv", index=False)
    importance.rename("mean_gain").to_csv(out / "ml_feature_importance.csv", index_label="feature")
    return summary, importance


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    summary, importance = run()
    print(summary.round(3).to_string(index=False))
    print("\nLightGBM gain, share of total:")
    print((importance / importance.sum()).round(3).to_string())


if __name__ == "__main__":
    main()
