"""Research building blocks on small hand-made inputs with known answers."""

import numpy as np
import pandas as pd
import pytest

from research.backtest import long_short_weights, performance, run_long_short
from research.factor_ic import rank_ic, summarize
from research.ml_model import EMBARGO_DAYS, PURGE_DAYS, walk_forward_splits


def panel(months: int = 3, names: int = 30) -> pd.DataFrame:
    dates = pd.date_range("2020-01-31", periods=months, freq="ME")
    rows = [
        {"trade_date": d, "security_id": f"S{i:02d}", "signal": float(i), "fwd_ret_21d": i / 1000}
        for d in dates
        for i in range(names)
    ]
    df = pd.DataFrame(rows)
    df["hold_ret"] = df["fwd_ret_21d"]
    return df


def test_rank_ic_is_one_for_a_perfect_ranking() -> None:
    p = panel()
    ic = rank_ic(p, p["signal"])
    assert len(ic) == 3 and np.allclose(ic, 1.0)
    assert np.allclose(rank_ic(p, -p["signal"]), -1.0)


def test_rank_ic_skips_thin_cross_sections() -> None:
    p = panel(names=10)
    assert rank_ic(p, p["signal"]).empty


def test_summarize_t_stat() -> None:
    ic = pd.Series([0.1, 0.0, 0.2, 0.1])
    out = summarize(ic)
    assert out["mean_ic"] == pytest.approx(0.1)
    assert out["t_stat"] == pytest.approx(0.1 / (ic.std() / 2))


def test_long_short_weights_are_dollar_neutral() -> None:
    w = long_short_weights(pd.Series(np.arange(50.0), index=[f"S{i}" for i in range(50)]))
    assert w[w > 0].sum() == pytest.approx(1.0)
    assert w[w < 0].sum() == pytest.approx(-1.0)
    assert set(w[w > 0].index) == {f"S{i}" for i in range(40, 50)}


def test_long_short_returns_turnover_and_costs() -> None:
    p = panel(months=2)
    monthly = run_long_short(p, p["signal"], cost_bps=10)
    # Top quintile (S24..S29) minus bottom (S00..S05): mean 26.5/1000 - 2.5/1000.
    assert monthly["gross_ret"].iloc[0] == pytest.approx(0.024)
    # Month 1 builds the whole two-dollar book; month 2 holds it unchanged.
    assert monthly["turnover"].tolist() == pytest.approx([0.5, 0.0])
    assert monthly["net_ret"].iloc[0] == pytest.approx(0.024 - 2 * 10 / 1e4)
    assert monthly["net_ret"].iloc[1] == pytest.approx(0.024)


def test_max_drawdown() -> None:
    monthly = pd.DataFrame({"net_ret": [0.1, -0.5, 0.2], "gross_ret": 0.0, "turnover": 0.0})
    # Wealth 1.1 -> 0.55 -> 0.66: the worst drop from a peak is 50%.
    assert performance(monthly)["max_drawdown"] == pytest.approx(-0.5)


def test_walk_forward_purges_overlapping_labels() -> None:
    days = pd.bdate_range("2018-01-01", "2022-12-31")
    month_ends = days.to_series().groupby(days.to_period("M")).max()
    p = pd.DataFrame({"trade_date": month_ends.to_numpy()})
    p["trading_day_index"] = [days.get_loc(d) + 1 for d in p["trade_date"]]

    splits = walk_forward_splits(p)
    assert [year for year, _, _ in splits] == [2021, 2022]
    for _, train, test in splits:
        first_test = p.loc[test, "trading_day_index"].min()
        last_train = p.loc[train, "trading_day_index"].max()
        assert first_test - last_train > PURGE_DAYS + EMBARGO_DAYS - 1
        assert not (train & test).any()
