"""Streamlit dashboard over the gold warehouse and the research outputs.

Three tabs:
  Data quality     the dq_* models: survivorship, restatements, adjustment
                   reconciliation, trading-day gaps, ticks, macro revisions
  Point in time    one security's fundamentals with every version and the day
                   it became known, and a feature as point-in-time vs naive
  Research         the CSVs and chart written by the research modules

Read-only: it opens the DuckDB file in read-only mode and never writes.

Usage: streamlit run dashboard/app.py   (or `make dashboard`)
"""

from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

from common.lake import Lake
from research.data import NAIVE, POINT_IN_TIME, dataset_label

PIT_COLOR, NAIVE_COLOR = "#257de0", "#f47230"


@st.cache_resource
def connection() -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(Lake.from_env().warehouse), read_only=True)


def query(sql: str, params: list | None = None) -> pd.DataFrame:
    return connection().execute(sql, params or []).df()


def research_file(name: str) -> Path:
    return Lake.from_env().root / "research" / name


def data_quality_tab() -> None:
    st.subheader("Survivorship")
    st.caption(
        "Names that left the universe during the sample, and whether the price source "
        "still serves their history. A backtest on survivors only drops all of them."
    )
    st.dataframe(query("select * from dq_survivorship"), hide_index=True)

    st.subheader("Restatements")
    st.caption("How often a reported number was later changed, and by how much (relative).")
    st.dataframe(
        query("select * from dq_restatements order by metric, period_type"), hide_index=True
    )

    st.subheader("Adjustment reconciliation")
    st.caption(
        "My split and dividend adjustment against the vendor's. Return mismatches are the "
        "dates where one side handled a corporate action differently."
    )
    st.dataframe(
        query(
            """
            select s.current_ticker, r.*
            from dq_adjustment_reconciliation as r
            inner join dim_security as s using (security_id)
            where r.level_outlier_rows > 0 or r.return_mismatch_rows > 0
            order by r.return_mismatch_rows desc
            """
        ),
        hide_index=True,
    )

    left, right = st.columns(2)
    with left:
        st.subheader("Trading-day gaps")
        st.dataframe(
            query(
                """
                select s.current_ticker, g.*
                from dq_trading_day_gaps as g
                inner join dim_security as s using (security_id)
                where g.missing_days > 0
                order by g.missing_days desc
                """
            ),
            hide_index=True,
        )
    with right:
        st.subheader("Macro revisions")
        st.dataframe(query("select * from dq_macro_revisions"), hide_index=True)

    st.subheader("Synthetic ticks: rejected rows")
    st.dataframe(query("select * from dq_tick_rejections"), hide_index=True)


def point_in_time_tab() -> None:
    securities = query(
        """
        select security_id, current_ticker, company_name
        from dim_security
        where filings_with_fundamentals > 0
        order by current_ticker
        """
    )
    labels = securities["current_ticker"] + "  " + securities["company_name"].fillna("")
    choice = st.selectbox("Security", labels.index, format_func=lambda i: labels[i])
    security_id = securities.loc[choice, "security_id"]

    metric = st.selectbox(
        "Metric",
        ["net_income", "revenue", "total_assets", "total_equity", "shares_outstanding"],
    )
    versions = query(
        """
        select period_type, period_end, fiscal_year, fiscal_period, form, value,
               version_number, is_restatement, restatement_pct, filed_date, known_date,
               known_date_source, accession
        from fct_fundamentals_pit
        where security_id = ? and metric = ?
        order by period_end desc, version_number
        """,
        [security_id, metric],
    )
    restated = int(versions["is_restatement"].sum())
    st.caption(
        f"{len(versions)} versions, {restated} of them restatements. known_date is the first "
        "trading day a close-of-day backtest may use the number."
    )
    st.dataframe(versions, hide_index=True)

    feature = st.selectbox(
        "Feature", ["earnings_change", "earnings_yield", "roa", "book_to_market", "asset_growth"]
    )
    both = query(
        f"""
        select p.trade_date, p.{feature} as "point-in-time", n.{feature} as naive
        from {POINT_IN_TIME} as p
        inner join {NAIVE} as n using (security_id, trade_date)
        where p.security_id = ?
        order by p.trade_date
        """,
        [security_id],
    )
    st.caption(
        "The naive line moves first: it uses each number from its period end, weeks "
        "before it was public, and uses restated values from the start."
    )
    st.line_chart(
        both, x="trade_date", y=["point-in-time", "naive"], color=[PIT_COLOR, NAIVE_COLOR]
    )


def research_tab() -> None:
    chart = research_file("leakage_demo.png")
    if not chart.exists():
        st.info("No research outputs yet. Run `make research`.")
        return
    st.image(str(chart))
    for title, name in [
        ("Look-ahead: point-in-time vs naive", "leakage_summary.csv"),
        ("Factor rank IC", "factor_ic_summary.csv"),
        ("Quintile long-short backtests, net of costs", "backtest_summary.csv"),
        ("LightGBM vs linear, walk-forward", "ml_summary.csv"),
    ]:
        path = research_file(name)
        if path.exists():
            st.subheader(title)
            st.dataframe(pd.read_csv(path).round(3), hide_index=True)


def main() -> None:
    st.set_page_config(page_title="PIT equity data platform", layout="wide")
    st.title("Point-in-time equity research data")
    st.caption(dataset_label())
    if not Lake.from_env().warehouse.exists():
        st.error(f"No warehouse at {Lake.from_env().warehouse}. Run `make dbt-build` first.")
        return
    dq, pit, research = st.tabs(["Data quality", "Point in time", "Research"])
    with dq:
        data_quality_tab()
    with pit:
        point_in_time_tab()
    with research:
        research_tab()


main()
