"""Loading the research panel from the gold warehouse.

The research layer works on a monthly panel: one row per (security, month-end
trading day). Two return columns come with it, for two different jobs:

  fwd_ret_21d   the label from research_labels_daily: close to close 21 trading
                days later. Used for information coefficients and as the
                ML target, so every month is measured over the same horizon.
  hold_ret      month-end to next month-end, what a monthly-rebalanced
                portfolio actually earns. Used by the backtest, because
                months have 19 to 23 trading days and a 21-day return would
                leave small gaps and overlaps between holding periods.

Both run to the last available price when a security stops trading, so
delisted names stay in the sample instead of quietly disappearing.
"""

from pathlib import Path

import duckdb
import pandas as pd

from common.lake import Lake
from common.settings import load_config

STOCK_FEATURES = [
    "mom_12_1",
    "reversal_1m",
    "vol_60d",
    "book_to_market",
    "earnings_yield",
    "asset_growth",
    "roa",
    "earnings_change",
]
FUNDAMENTAL_FEATURES = [
    "book_to_market",
    "earnings_yield",
    "asset_growth",
    "roa",
    "earnings_change",
]
MACRO_FEATURES = ["yield_curve_slope", "cpi_yoy", "fed_funds_rate"]

# Direction the literature expects each feature to predict returns in. I orient
# every signal this way before computing ICs or sorting portfolios, so a positive
# IC always means "worked as expected". reversal_1m is already sign-flipped in dbt.
EXPECTED_SIGN = {
    "mom_12_1": 1,
    "reversal_1m": 1,
    "vol_60d": -1,  # low-volatility anomaly
    "book_to_market": 1,
    "earnings_yield": 1,
    "asset_growth": -1,  # investment factor: high asset growth underperforms
    "roa": 1,
    "earnings_change": 1,  # post-earnings-announcement drift
}

POINT_IN_TIME = "research_features_daily"
NAIVE = "research_features_naive_daily"

# Below this price a stock is too illiquid for the 10 bps cost assumption.
MIN_PRICE = 1.0


def connect() -> duckdb.DuckDBPyConnection:
    path = Lake.from_env().warehouse
    if not path.exists():
        raise FileNotFoundError(f"{path} does not exist; run `make dbt-build` first")
    return duckdb.connect(str(path), read_only=True)


def output_dir() -> Path:
    """Research outputs live next to the data they came from, so fixture and real runs never mix."""
    path = Lake.from_env().root / "research"
    path.mkdir(parents=True, exist_ok=True)
    return path


def dataset_label() -> str:
    return load_config("universe").get("dataset_label", "unlabeled dataset")


def monthly_panel(
    con: duckdb.DuckDBPyConnection, features_table: str = POINT_IN_TIME
) -> pd.DataFrame:
    if features_table not in (POINT_IN_TIME, NAIVE):
        raise ValueError(features_table)
    feature_start = load_config("universe")["feature_start_date"]
    columns = ", ".join(f"f.{c}" for c in STOCK_FEATURES + MACRO_FEATURES)
    query = f"""
        with month_ends as (
            select
                trade_date,
                trading_day_index,
                lead(trade_date) over (order by trade_date) as next_month_end
            from dim_trading_calendar
            where is_month_end
        ),

        panel as (
            select
                f.security_id,
                f.trade_date,
                m.trading_day_index,
                m.next_month_end,
                f.close,
                f.adj_close,
                {columns}
            from {features_table} as f
            inner join month_ends as m on f.trade_date = m.trade_date
            where f.trade_date >= ?
        )

        select
            p.* exclude (close, adj_close, next_month_end),
            s.is_delisted,
            l.fwd_ret_21d,
            l.fwd_ret_21d_hits_delisting,
            px.adj_close / p.adj_close - 1 as hold_ret,
            px.trade_date as hold_end_date,
            px.trade_date < p.next_month_end as hold_hits_delisting
        from panel as p
        inner join dim_security as s on p.security_id = s.security_id
        left join research_labels_daily as l
            on p.security_id = l.security_id and p.trade_date = l.trade_date
        asof left join fct_prices_daily as px
            on p.security_id = px.security_id and p.next_month_end >= px.trade_date
        where p.close >= ? and p.next_month_end is not null
        order by p.trade_date, p.security_id
    """
    return con.execute(query, [feature_start, MIN_PRICE]).df()


def oriented(panel: pd.DataFrame, feature: str) -> pd.Series:
    return EXPECTED_SIGN[feature] * panel[feature]
