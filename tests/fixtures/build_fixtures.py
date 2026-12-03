"""Build a FIXTURE raw zone: fictional companies, generated data, real file formats.

Nothing in here is real market data. The point is to exercise every code path
of the pipeline without API keys, in CI and on a laptop, with known answers:

  RSTA   FY2019 revenue and net income restated by a 10-K/A
  SPLT   4:1 split on 2020-08-31
  NEWN   renamed from OLDN on 2020-03-02; Tiingo has the history under NEWN only
  LATE   every filing accepted after 16:00 ET
  VNDR   the vendor's adjusted close misses one dividend
  SUCC   successor issuer: CIK 9000090 until 2019-07-01, then CIK 9000091
  ACQD   acquired, last trading day 2021-06-30
  BKRP   bankrupt, delisted 2020-11-13; Tiingo keeps the history under BKRPQ
  RECY   acquired 2019-05-31; ticker reissued to another company in 2022
  FX46   IPO on 2019-06-14
  FX10   fiscal year ends in June
  FX12/13/14  report net income, equity and shares under fallback XBRL concepts

Prices react to earnings on the day a filing becomes public, which is what
makes look-ahead bias visible in the leakage demo.

The files are written exactly where and how the ingestion clients would write
them, in two batches (2025-01-02 and 2025-01-03) so that the "latest batch
wins" and MERGE paths run too.

Usage: python -m tests.fixtures.build_fixtures [--out data_fixture]
"""

import argparse
import io
import json
import zipfile
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from pandas.tseries.holiday import (
    AbstractHolidayCalendar,
    GoodFriday,
    Holiday,
    USLaborDay,
    USMartinLutherKingJr,
    USMemorialDay,
    USPresidentsDay,
    USThanksgivingDay,
    nearest_workday,
)

from common.lake import Lake
from common.raw_zone import write_raw

START = date(2017, 1, 3)
END = date(2024, 12, 31)
BATCH_1 = datetime(2025, 1, 2, 6, 0, tzinfo=UTC)
BATCH_2 = datetime(2025, 1, 3, 6, 0, tzinfo=UTC)
FIRST_FISCAL_YEAR = 2016
SEED = 20250102


class FixtureExchangeCalendar(AbstractHolidayCalendar):
    rules = [  # noqa: RUF012
        Holiday("NewYearsDay", month=1, day=1, observance=nearest_workday),
        USMartinLutherKingJr,
        USPresidentsDay,
        GoodFriday,
        USMemorialDay,
        Holiday("Juneteenth", month=6, day=19, start_date="2022-01-01", observance=nearest_workday),
        Holiday("IndependenceDay", month=7, day=4, observance=nearest_workday),
        USLaborDay,
        USThanksgivingDay,
        Holiday("Christmas", month=12, day=25, observance=nearest_workday),
    ]


def trading_days(start: date, end: date) -> list[date]:
    holidays = FixtureExchangeCalendar().holidays(start, end)
    return [d.date() for d in pd.bdate_range(start, end) if d not in holidays]


TRADING_DAYS = trading_days(date(2013, 1, 2), date(2025, 3, 31))
TRADING_SET = set(TRADING_DAYS)


def next_trading_day(d: date, include_same: bool = False) -> date:
    d = d if include_same else d + timedelta(days=1)
    if d > TRADING_DAYS[-1]:
        raise ValueError(f"{d} is past the fixture calendar")
    while d not in TRADING_SET:
        d += timedelta(days=1)
    return d


@dataclass
class Company:
    ticker: str
    name: str
    cik: int
    tiingo_ticker: str | None = None
    exchange: str = "NYSE"
    list_start: date = START
    list_end: date = END
    late_filer: bool = False
    fiscal_year_end_month: int = 12
    revenue_style: str = "switch"  # revenues | switch | both
    net_income_concept: str = "NetIncomeLoss"
    equity_concept: str = "StockholdersEquity"
    shares_on_cover: bool = True
    splits: dict[date, float] = field(default_factory=dict)
    pays_dividend: bool = False
    vendor_missed_dividend: date | None = None
    predecessor_cik: int | None = None
    predecessor_until: date | None = None
    sic: str = "3570"
    in_universe: bool = True


def build_companies(rng: np.random.Generator) -> list[Company]:
    companies = []
    styles = ["revenues", "switch", "switch", "both"]
    for i in range(1, 47):
        companies.append(
            Company(
                ticker=f"FX{i:02d}",
                name=f"Fixture Company {i:02d} Inc",
                cik=9000000 + i,
                exchange="NASDAQ" if i % 3 == 0 else "NYSE",
                revenue_style=styles[i % 4],
                pays_dividend=i % 2 == 0,
                list_start=date(2019, 6, 14) if i == 46 else START,
                fiscal_year_end_month=6 if i == 10 else 12,
                net_income_concept="ProfitLoss" if i == 12 else "NetIncomeLoss",
                equity_concept=(
                    "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"
                    if i == 13
                    else "StockholdersEquity"
                ),
                shares_on_cover=i != 14,
                splits={date(2022, 6, 6): 2.0} if i == 7 else {},
            )
        )
    companies += [
        Company("RSTA", "Restatement Example Corp", 9000061, pays_dividend=True),
        Company("SPLT", "Split Example Inc", 9000062, splits={date(2020, 8, 31): 4.0}),
        Company("NEWN", "Newname Holdings Inc", 9000063, exchange="NASDAQ"),
        Company("LATE", "Late Filer Corp", 9000064, late_filer=True),
        Company(
            "VNDR",
            "Vendor Check Co",
            9000065,
            pays_dividend=True,
            vendor_missed_dividend=date(2021, 8, 3),
        ),
        Company(
            "SUCC",
            "Successor Group Inc",
            9000091,
            predecessor_cik=9000090,
            predecessor_until=date(2019, 7, 1),
        ),
        Company("ACQD", "Acquired Target Inc", 9000081, list_end=date(2021, 6, 30)),
        Company(
            "BKRP",
            "Bankrupt Retail Corp",
            9000082,
            tiingo_ticker="BKRPQ",
            list_end=date(2021, 12, 31),
        ),
        Company("RECY", "Recycled Ticker Corp", 9000083, list_end=date(2019, 5, 31)),
    ]
    # Filers outside the universe: they are in the bulk zip and must be filtered out.
    companies += [
        Company(f"NZ{i:02d}", f"Other Filer {i:02d} LLC", 9000100 + i, in_universe=False)
        for i in range(1, 16)
    ]
    return companies


# ---------------------------------------------------------------- fundamentals


@dataclass
class Filing:
    cik: int
    accession: str
    form: str
    fiscal_year: int
    fiscal_period: str  # Q1 Q2 Q3 FY
    period_end: date
    accepted_at_et: datetime
    filing_date: date


@dataclass
class Fact:
    taxonomy: str
    concept: str
    unit: str
    start: date | None
    end: date
    value: float
    filing: Filing


def quarter_ends(fye_month: int, fiscal_year: int) -> list[date]:
    """Period ends of Q1, Q2, Q3, FY for a fiscal year ending in fye_month."""
    ends = []
    for k in range(4, 0, -1):
        month = fye_month - 3 * (k - 1)
        year = fiscal_year
        while month <= 0:
            month += 12
            year -= 1
        ends.append(_month_end(year, month))
    return ends


def _month_end(year: int, month: int) -> date:
    return (pd.Timestamp(year=year, month=month, day=1) + pd.offsets.MonthEnd(0)).date()


def acceptance(rng: np.random.Generator, target: date, late: bool) -> tuple[datetime, date]:
    """Acceptance time (Eastern) and the filing date EDGAR assigns to it.

    EDGAR gives anything accepted after 17:30 ET the next business day's filing date.
    """
    day = next_trading_day(target, include_same=True)
    if late or rng.random() < 0.55:
        minutes = int(rng.integers(16 * 60 + 5, 21 * 60))
    else:
        minutes = int(rng.integers(6 * 60, 15 * 60 + 50))
    accepted = datetime.combine(day, time(minutes // 60, minutes % 60, int(rng.integers(0, 60))))
    filing_date = next_trading_day(day) if minutes >= 17 * 60 + 30 else day
    return accepted, filing_date


@dataclass
class TruePeriod:
    """Underlying values for one fiscal quarter."""

    start: date
    end: date
    revenue: float
    net_income: float
    operating_cash_flow: float
    assets: float
    equity: float
    shares: float


def simulate_quarters(
    rng: np.random.Generator, c: Company, market_cap: float, price: float
) -> list[TruePeriod]:
    equity = market_cap * rng.uniform(0.25, 0.7)
    assets = equity / rng.uniform(0.3, 0.6)
    shares = market_cap / price
    turnover = rng.uniform(0.12, 0.3)
    margin = rng.uniform(0.05, 0.2)
    periods = []
    for fy in range(FIRST_FISCAL_YEAR - 1, 2025):
        ends = quarter_ends(c.fiscal_year_end_month, fy)
        for i, end in enumerate(ends):
            start = (
                ends[i - 1] if i else quarter_ends(c.fiscal_year_end_month, fy - 1)[-1]
            ) + timedelta(days=1)
            margin = float(np.clip(margin + rng.normal(0, 0.02), -0.15, 0.35))
            assets *= 1 + rng.normal(0.015, 0.02)
            revenue = assets * turnover * (1 + rng.normal(0, 0.05))
            net_income = revenue * margin
            equity = max(equity + net_income * 0.6, assets * 0.1)
            shares *= 1 - rng.uniform(0, 0.005)
            for split_day, ratio in c.splits.items():
                if start <= split_day <= end:
                    shares *= ratio
            periods.append(
                TruePeriod(
                    start,
                    end,
                    revenue,
                    net_income,
                    net_income * rng.uniform(1.0, 1.6),
                    assets,
                    equity,
                    shares,
                )
            )
    return periods


def build_filings_and_facts(
    rng: np.random.Generator, c: Company, periods: list[TruePeriod]
) -> tuple[list[Filing], list[Fact]]:
    """Every 10-Q/10-K the company files, with current values and prior-period comparatives.

    `reported` holds the latest number the company has published for each
    (metric, start, end). Comparatives repeat it, and occasionally revise it,
    which is exactly how restatements show up in XBRL.
    """
    filings: list[Filing] = []
    facts: list[Fact] = []
    reported: dict[tuple[str, date | None, date], float] = {}
    seq = 0
    by_end = {p.end: p for p in periods}

    def cik_for(day: date) -> int:
        if c.predecessor_cik and day < c.predecessor_until:
            return c.predecessor_cik
        return c.cik

    def report(
        metric: str, start: date | None, end: date, true_value: float, filing: Filing
    ) -> None:
        key = (metric, start, end)
        if key in reported:
            value = reported[key]
            # Ordinary reclassifications: ~3% of comparatives come back slightly different.
            if c.ticker.startswith("FX") and rng.random() < 0.03:
                value = round(value * (1 + rng.choice([-1, 1]) * rng.uniform(0.005, 0.05)))
        else:
            value = round(true_value)
        reported[key] = value
        for taxonomy, concept, unit in concepts_for(c, metric, filing.filing_date):
            v = value * 1.02 if concept == "Revenues" and c.revenue_style == "both" else value
            facts.append(Fact(taxonomy, concept, unit, start, end, float(round(v)), filing))

    quarters = [p for p in periods if p.end >= date(FIRST_FISCAL_YEAR, 1, 1)]
    for p in quarters:
        fy, fp = fiscal_label(c, p.end)
        is_annual = fp == "FY"
        lag = rng.integers(50, 62) if is_annual else rng.integers(35, 45)
        accepted, filing_date = acceptance(rng, p.end + timedelta(days=int(lag)), c.late_filer)
        if filing_date > END:
            continue
        if c.list_start > START and filing_date < c.list_start:
            continue  # IPO: no 10-Q/10-K before the listing
        if filing_date > c.list_end:
            break
        seq += 1
        cik = cik_for(filing_date)
        filing = Filing(
            cik,
            f"{cik:010d}-{filing_date.year % 100:02d}-{seq:06d}",
            "10-K" if is_annual else "10-Q",
            fy,
            fp,
            p.end,
            accepted,
            filing_date,
        )
        filings.append(filing)

        fy_start = fiscal_year_start(c, p.end)
        prior_end = _shift_year(p.end, -1)
        prior = by_end.get(prior_end)
        ytd = [q for q in periods if fy_start <= q.end <= p.end]
        prior_ytd = [q for q in periods if _shift_year(fy_start, -1) <= q.end <= prior_end]

        if is_annual:
            for back in range(3):
                end = _shift_year(p.end, -back)
                start = _shift_year(fy_start, -back)
                year = [q for q in periods if start <= q.end <= end]
                if len(year) == 4:
                    for metric in ("revenue", "net_income", "operating_cash_flow"):
                        report(metric, start, end, sum(getattr(q, metric) for q in year), filing)
        else:
            for metric in ("revenue", "net_income"):
                report(metric, p.start, p.end, getattr(p, metric), filing)
                if prior:
                    report(metric, prior.start, prior.end, getattr(prior, metric), filing)
            report(
                "operating_cash_flow",
                fy_start,
                p.end,
                sum(q.operating_cash_flow for q in ytd),
                filing,
            )
            if prior and len(prior_ytd) == len(ytd):
                report(
                    "operating_cash_flow",
                    _shift_year(fy_start, -1),
                    prior_end,
                    sum(q.operating_cash_flow for q in prior_ytd),
                    filing,
                )

        last_fye = p.end if is_annual else fy_start - timedelta(days=1)
        balance_dates = [p.end, last_fye if not is_annual else _shift_year(p.end, -1)]
        for end in balance_dates:
            q = by_end.get(end)
            if q:
                report("total_assets", None, end, q.assets, filing)
                report("total_equity", None, end, q.equity, filing)
        cover_date = filing_date - timedelta(days=int(rng.integers(3, 12)))
        report(
            "shares_outstanding", None, cover_date if c.shares_on_cover else p.end, p.shares, filing
        )

    if c.ticker == "RSTA":
        filings, facts = add_restatement(c, filings, facts, reported, rng)
    return filings, facts


def add_restatement(
    c: Company,
    filings: list[Filing],
    facts: list[Fact],
    reported: dict,
    rng: np.random.Generator,
) -> tuple[list[Filing], list[Fact]]:
    """10-K/A for FY2019: revenue cut 6%, net income cut 20%.

    Later filings' comparatives were generated from the original numbers, so
    they are corrected too: once restated, a number stays restated.
    """
    original = next(f for f in filings if f.form == "10-K" and f.fiscal_year == 2019)
    accepted, filing_date = acceptance(rng, date(2020, 6, 15), late=False)
    amendment = Filing(
        c.cik,
        f"{c.cik:010d}-20-900001",
        "10-K/A",
        2019,
        "FY",
        original.period_end,
        accepted,
        filing_date,
    )
    fy_start = date(2019, 1, 1)
    factors = {"revenue": 0.94, "net_income": 0.80}
    restated = []
    for fact in facts:
        metric = metric_of(fact.concept)
        if metric in factors and fact.start == fy_start and fact.end == original.period_end:
            if fact.filing is original:
                restated.append(
                    Fact(
                        fact.taxonomy,
                        fact.concept,
                        fact.unit,
                        fact.start,
                        fact.end,
                        float(round(fact.value * factors[metric])),
                        amendment,
                    )
                )
            elif fact.filing.filing_date > amendment.filing_date:
                fact.value = float(round(fact.value * factors[metric]))
    filings.append(amendment)
    return filings, facts + restated


def metric_of(concept: str) -> str:
    if concept in REVENUE_CONCEPTS:
        return "revenue"
    return {
        "NetIncomeLoss": "net_income",
        "ProfitLoss": "net_income",
        "NetCashProvidedByUsedInOperatingActivities": "operating_cash_flow",
        "Assets": "total_assets",
        "StockholdersEquity": "total_equity",
        "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest": "total_equity",
        "EntityCommonStockSharesOutstanding": "shares_outstanding",
        "CommonStockSharesOutstanding": "shares_outstanding",
    }[concept]


REVENUE_CONCEPTS = {
    "Revenues",
    "SalesRevenueNet",
    "RevenueFromContractWithCustomerExcludingAssessedTax",
}


def concepts_for(c: Company, metric: str, filed: date) -> list[tuple[str, str, str]]:
    usd = "USD"
    if metric == "revenue":
        asc606 = filed >= date(2018, 4, 1)
        new = "RevenueFromContractWithCustomerExcludingAssessedTax" if asc606 else "SalesRevenueNet"
        if c.revenue_style == "revenues":
            return [("us-gaap", "Revenues", usd)]
        if c.revenue_style == "both" and asc606:
            return [("us-gaap", "Revenues", usd), ("us-gaap", new, usd)]
        return [("us-gaap", new, usd)]
    if metric == "net_income":
        return [("us-gaap", c.net_income_concept, usd)]
    if metric == "operating_cash_flow":
        return [("us-gaap", "NetCashProvidedByUsedInOperatingActivities", usd)]
    if metric == "total_assets":
        return [("us-gaap", "Assets", usd)]
    if metric == "total_equity":
        return [("us-gaap", c.equity_concept, usd)]
    if c.shares_on_cover:
        return [("dei", "EntityCommonStockSharesOutstanding", "shares")]
    return [("us-gaap", "CommonStockSharesOutstanding", "shares")]


def fiscal_label(c: Company, period_end: date) -> tuple[int, str]:
    fy = period_end.year if period_end.month <= c.fiscal_year_end_month else period_end.year + 1
    ends = quarter_ends(c.fiscal_year_end_month, fy)
    return fy, ["Q1", "Q2", "Q3", "FY"][ends.index(period_end)]


def fiscal_year_start(c: Company, period_end: date) -> date:
    fy, _ = fiscal_label(c, period_end)
    return quarter_ends(c.fiscal_year_end_month, fy - 1)[-1] + timedelta(days=1)


def _shift_year(d: date, years: int) -> date:
    # Only called with quarter ends and the day after them, so Feb 29 never occurs.
    return date(d.year + years, d.month, d.day)


def companyfacts_json(c: Company, cik: int, facts: list[Fact]) -> dict:
    mine = [f for f in facts if f.filing.cik == cik]
    latest: dict[tuple, Fact] = {}
    for f in mine:
        key = (f.concept, f.unit, f.start, f.end)
        if key not in latest or f.filing.filing_date >= latest[key].filing.filing_date:
            latest[key] = f
    tree: dict = {}
    for f in mine:
        entry = {
            "end": f.end.isoformat(),
            "val": int(f.value),
            "accn": f.filing.accession,
            "fy": f.filing.fiscal_year,
            "fp": f.filing.fiscal_period,
            "form": f.filing.form,
            "filed": f.filing.filing_date.isoformat(),
        }
        if f.start:
            entry = {"start": f.start.isoformat(), **entry}
        if latest[(f.concept, f.unit, f.start, f.end)] is f:
            entry["frame"] = frame_name(f)
        node = tree.setdefault(f.taxonomy, {}).setdefault(
            f.concept, {"label": f.concept, "description": f"Fixture {f.concept}", "units": {}}
        )
        node["units"].setdefault(f.unit, []).append(entry)
    name = c.name if cik == c.cik else "Predecessor Holdings Inc"
    return {"cik": cik, "entityName": name, "facts": tree}


def frame_name(f: Fact) -> str:
    q = (f.end.month - 1) // 3 + 1
    if f.start is None:
        return f"CY{f.end.year}Q{q}I"
    days = (f.end - f.start).days
    return f"CY{f.end.year}" if days > 300 else f"CY{f.end.year}Q{q}"


def submissions_json(
    c: Company, cik: int, filings: list[Filing], split_pages: bool
) -> tuple[dict, dict | None]:
    mine = sorted(
        (f for f in filings if f.cik == cik), key=lambda f: f.accepted_at_et, reverse=True
    )
    columns = {
        "accessionNumber": [f.accession for f in mine],
        "filingDate": [f.filing_date.isoformat() for f in mine],
        "reportDate": [f.period_end.isoformat() for f in mine],
        # EDGAR writes Eastern time with a trailing Z. The Z does not mean UTC.
        "acceptanceDateTime": [f.accepted_at_et.strftime("%Y-%m-%dT%H:%M:%S.000Z") for f in mine],
        "form": [f.form for f in mine],
        "primaryDocument": [f"{c.ticker.lower()}-{f.period_end:%Y%m%d}.htm" for f in mine],
        "isXBRL": [1 for _ in mine],
    }
    extra = None
    files = []
    if split_pages and len(mine) > 12:
        cut = 12
        recent = {k: v[:cut] for k, v in columns.items()}
        extra = {k: v[cut:] for k, v in columns.items()}
        files = [
            {
                "name": f"CIK{cik:010d}-submissions-001.json",
                "filingCount": len(mine) - cut,
                "filingFrom": mine[-1].filing_date.isoformat(),
                "filingTo": mine[cut].filing_date.isoformat(),
            }
        ]
        columns = recent
    is_current = cik == c.cik and c.list_end >= END and c.in_universe
    doc = {
        "cik": str(cik),
        "entityType": "operating",
        "sic": c.sic,
        "sicDescription": "Fixture industry",
        "name": c.name if cik == c.cik else "Predecessor Holdings Inc",
        "tickers": [c.ticker] if is_current else [],
        "exchanges": [c.exchange] if is_current else [],
        "fiscalYearEnd": _month_end(2020, c.fiscal_year_end_month).strftime("%m%d"),
        "formerNames": (
            [
                {
                    "name": "Oldname Holdings Inc",
                    "from": "2010-01-01T00:00:00.000Z",
                    "to": "2020-02-28T00:00:00.000Z",
                }
            ]
            if c.ticker == "NEWN"
            else []
        ),
        "filings": {"recent": columns, "files": files},
    }
    return doc, extra


# ---------------------------------------------------------------- prices


def simulate_prices(
    rng: np.random.Generator,
    c: Company,
    market: dict[date, float],
    announcements: dict[date, float],
    price0: float,
    base_volume: float,
) -> pd.DataFrame:
    """Raw (unadjusted) daily bars plus dividend and split columns, Tiingo style.

    On a split day the previous close is divided by the split ratio before the
    day's return is applied. On an ex-dividend day the close drops by the
    dividend, so the total return including the dividend is still r.
    """
    days = [d for d in TRADING_DAYS if c.list_start <= d <= c.list_end]
    sigma = rng.uniform(0.01, 0.022)
    beta = rng.uniform(0.6, 1.4)
    ex_dates = dividend_ex_dates(days) if c.pays_dividend else set()
    prev_close = price0
    shares_per_original_share = 1.0
    rows = []
    for d in days:
        r = beta * market[d] + rng.normal(0, sigma) + announcements.get(d, 0.0)
        if c.ticker == "BKRP":
            r -= 0.004 if d < date(2020, 11, 13) else 0.001
        if c.ticker == "ACQD" and d >= date(2021, 3, 15):
            r = 0.25 if d == date(2021, 3, 15) else rng.normal(0, 0.002)
        split = c.splits.get(d, 1.0)
        shares_per_original_share *= split
        reference = prev_close / split
        dividend = round(reference * 0.006, 2) if d in ex_dates else 0.0
        close = max(0.01, round(reference * (1 + r) - dividend, 2))
        open_ = max(0.01, round(reference * (1 + 0.3 * r + rng.normal(0, sigma * 0.3)), 2))
        high = round(max(open_, close) * (1 + abs(rng.normal(0, sigma * 0.4))), 2)
        low = max(0.01, round(min(open_, close) * (1 - abs(rng.normal(0, sigma * 0.4))), 2))
        volume = int(
            base_volume * shares_per_original_share * rng.lognormal(0, 0.3) * (1 + 5 * abs(r))
        )
        rows.append(
            {
                "day": d,
                "open": open_,
                "high": high,
                "low": low,
                "close": close,
                "volume": volume,
                "divCash": dividend,
                "splitFactor": split,
            }
        )
        prev_close = close
    return pd.DataFrame(rows)


def dividend_ex_dates(days: list[date]) -> set[date]:
    """Second trading day of Feb, May, Aug, Nov."""
    out = set()
    for year in range(2017, 2025):
        for month in (2, 5, 8, 11):
            in_month = [d for d in days if d.year == year and d.month == month]
            if len(in_month) > 1:
                out.add(in_month[1])
    return out


def vendor_adjusted(df: pd.DataFrame, missed_dividend: date | None) -> pd.DataFrame:
    """Back-adjust for splits and dividends the way most vendors do.

    A dividend D on ex-date E scales every earlier price by (1 - D / close the
    day before E); a k-for-1 split scales earlier prices by 1/k.
    """
    factor = np.ones(len(df))
    running = 1.0
    closes = df["close"].to_numpy()
    for i in range(len(df) - 1, 0, -1):
        factor[i] = running
        div = df["divCash"].iat[i]
        if div and df["day"].iat[i] != missed_dividend:
            running *= 1 - div / closes[i - 1]
        running /= df["splitFactor"].iat[i]
    factor[0] = running
    out = df.copy()
    for col in ("open", "high", "low", "close"):
        out["adj" + col.capitalize()] = (df[col] * factor).round(6)
    out["adjVolume"] = (df["volume"] / factor * _dividend_only(df, factor)).round().astype("int64")
    return out


def _dividend_only(df: pd.DataFrame, factor: np.ndarray) -> np.ndarray:
    """Split part of the factor only, so adjVolume moves with splits but not dividends."""
    split_only = np.ones(len(df))
    running = 1.0
    for i in range(len(df) - 1, 0, -1):
        split_only[i] = running
        running /= df["splitFactor"].iat[i]
    split_only[0] = running
    return factor / split_only


def tiingo_json(df: pd.DataFrame) -> bytes:
    records = []
    for row in df.itertuples(index=False):
        records.append(
            {
                "date": f"{row.day.isoformat()}T00:00:00.000Z",
                "close": row.close,
                "high": row.high,
                "low": row.low,
                "open": row.open,
                "volume": int(row.volume),
                "adjClose": row.adjClose,
                "adjHigh": row.adjHigh,
                "adjLow": row.adjLow,
                "adjOpen": row.adjOpen,
                "adjVolume": int(row.adjVolume),
                "divCash": float(row.divCash),
                "splitFactor": float(row.splitFactor),
            }
        )
    return json.dumps(records).encode()


# ---------------------------------------------------------------- macro


def alfred_monthly(
    rng: np.random.Generator,
    level0: float,
    drift: float,
    vol: float,
    release_lag_days: int,
    revisions: list[int],
    revision_size: float,
) -> list[dict]:
    """Monthly series with a first release and later revisions.

    `revisions` are extra days after the first release at which a new vintage
    is published. Each revision moves the value part of the way to its final level.
    """
    rows = []
    value = level0
    for month in pd.date_range("2013-01-01", "2024-10-01", freq="MS"):
        value = value * (1 + drift + rng.normal(0, vol))
        final = round(value, 3)
        first_release = next_trading_day(
            (month + pd.offsets.MonthEnd(0)).date() + timedelta(days=release_lag_days)
        )
        vintages = [(first_release, final + rng.normal(0, revision_size))]
        for extra in revisions:
            revised_on = first_release + timedelta(days=extra)
            if revised_on <= END:  # no vintages from the future
                vintages.append((next_trading_day(revised_on), None))
        n = len(vintages)
        for k, (start, _) in enumerate(vintages):
            weight = (k + 1) / n
            v = vintages[0][1] * (1 - weight) + final * weight if k else vintages[0][1]
            end = vintages[k + 1][0] - timedelta(days=1) if k + 1 < n else date(9999, 12, 31)
            rows.append(_alfred_row(month.date(), start, end, f"{v:.3f}"))
    return rows


def alfred_daily(rng: np.random.Generator, level0: float, vol: float) -> list[dict]:
    """Daily yields: published the next business day, never revised, '.' on holidays."""
    rows = []
    level = level0
    for d in pd.bdate_range("2013-01-02", "2024-12-31"):
        day = d.date()
        published = next_trading_day(day)
        if day not in TRADING_SET:
            rows.append(_alfred_row(day, published, date(9999, 12, 31), "."))
            continue
        level = max(0.05, level + rng.normal(0, vol))
        rows.append(_alfred_row(day, published, date(9999, 12, 31), f"{level:.2f}"))
    return rows


def _alfred_row(obs: date, start: date, end: date, value: str) -> dict:
    return {
        "realtime_start": start.isoformat(),
        "realtime_end": end.isoformat(),
        "date": obs.isoformat(),
        "value": value,
    }


def alfred_pages(rows: list[dict], page_size: int) -> list[bytes]:
    pages = []
    for offset in range(0, len(rows), page_size):
        pages.append(
            json.dumps(
                {
                    "realtime_start": "1776-07-04",
                    "realtime_end": "9999-12-31",
                    "observation_start": "1600-01-01",
                    "observation_end": "9999-12-31",
                    "units": "lin",
                    "output_type": 1,
                    "file_type": "json",
                    "order_by": "observation_date",
                    "sort_order": "asc",
                    "count": len(rows),
                    "offset": offset,
                    "limit": page_size,
                    "observations": rows[offset : offset + page_size],
                }
            ).encode()
        )
    return pages


def build_macro(lake: Lake, rng: np.random.Generator) -> None:
    series = {
        "CPIAUCSL": (
            alfred_monthly(rng, 230.0, 0.002, 0.002, 13, [365, 730], 0.15),
            "M",
            "Index 1982-1984=100",
        ),
        "UNRATE": (alfred_monthly(rng, 7.5, -0.004, 0.02, 6, [400], 0.05), "M", "Percent"),
        "PAYEMS": (
            alfred_monthly(rng, 135000.0, 0.0012, 0.001, 6, [30, 60, 400], 40.0),
            "M",
            "Thousands of Persons",
        ),
        "FEDFUNDS": (alfred_monthly(rng, 0.15, 0.0, 0.03, 1, [], 0.0), "M", "Percent"),
        "GDPC1": (alfred_quarterly(rng), "Q", "Billions of Chained 2017 Dollars"),
        "DGS10": (alfred_daily(rng, 2.0, 0.04), "D", "Percent"),
        "DGS2": (alfred_daily(rng, 0.3, 0.03), "D", "Percent"),
    }
    for series_id, (rows, freq, units) in series.items():
        # DGS10 is split over several pages to exercise pagination.
        page_size = 1500 if series_id == "DGS10" else 100000
        for i, body in enumerate(alfred_pages(rows, page_size)):
            write_raw(lake, "fred", "series_observations", f"{series_id}_p{i}.json", body, BATCH_1)
        meta = {
            "seriess": [
                {
                    "id": series_id,
                    "title": f"FIXTURE {series_id}",
                    "frequency_short": freq,
                    "units_short": units,
                    "seasonal_adjustment_short": "SA",
                    "last_updated": "2024-12-31 07:44:02-06",
                }
            ]
        }
        write_raw(lake, "fred", "series", f"{series_id}.json", json.dumps(meta).encode(), BATCH_1)


def alfred_quarterly(rng: np.random.Generator) -> list[dict]:
    """GDP: advance, second and third estimates a month apart, then an annual revision."""
    rows = []
    level = 18000.0
    for q in pd.date_range("2013-01-01", "2024-07-01", freq="QS"):
        level *= 1 + rng.normal(0.005, 0.006)
        if q.year == 2020 and q.month == 4:
            level *= 0.9
        final = level
        first = next_trading_day((q + pd.offsets.QuarterEnd(0)).date() + timedelta(days=28))
        starts = [
            first,
            next_trading_day(first + timedelta(days=30)),
            next_trading_day(first + timedelta(days=60)),
        ]
        annual = date(starts[-1].year + 1, 7, 26)
        starts = [s for s in [*starts, annual] if s <= END]
        starts = [next_trading_day(s, include_same=True) for s in starts]
        advance = final * (1 + rng.normal(0, 0.004))
        for k, start in enumerate(starts):
            weight = k / (len(starts) - 1)
            v = advance * (1 - weight) + final * weight
            end = starts[k + 1] - timedelta(days=1) if k + 1 < len(starts) else date(9999, 12, 31)
            rows.append(_alfred_row(q.date(), start, end, f"{v:.3f}"))
    return rows


# ---------------------------------------------------------------- assemble


def build(out: Path) -> None:
    rng = np.random.default_rng(SEED)
    lake = Lake(out)
    if lake.raw.exists():
        raise FileExistsError(f"{lake.raw} already exists; delete it first")

    companies = build_companies(rng)
    market = {d: rng.normal(0.0004, 0.011) for d in TRADING_DAYS}
    for d in TRADING_DAYS:
        if date(2020, 2, 20) <= d <= date(2020, 3, 23):
            market[d] -= 0.012
        elif date(2020, 3, 24) <= d <= date(2020, 6, 30):
            market[d] += 0.004

    ranks = rng.permutation(len(companies)) + 1
    all_filings: list[Filing] = []
    all_facts: list[Fact] = []
    prices: dict[str, pd.DataFrame] = {}
    for c, rank in zip(companies, ranks, strict=True):
        price0 = float(rng.uniform(20, 300))
        market_cap = float(rng.lognormal(np.log(2e10), 0.8))
        base_volume = 4e7 / rank  # Zipf-like: a few names trade most of the volume
        periods = simulate_quarters(rng, c, market_cap, price0)
        filings, facts = build_filings_and_facts(rng, c, periods)
        all_filings += filings
        all_facts += facts
        if c.in_universe and c.ticker != "RECY":
            announcements = earnings_reactions(c, filings, periods)
            df = simulate_prices(rng, c, market, announcements, price0, base_volume)
            prices[c.tiingo_ticker or c.ticker] = vendor_adjusted(df, c.vendor_missed_dividend)

    write_sec(lake, companies, all_filings, all_facts)
    write_tiingo(lake, companies, prices)
    build_macro(lake, rng)
    print(f"fixture raw zone written to {lake.raw}")


def earnings_reactions(
    c: Company, filings: list[Filing], periods: list[TruePeriod]
) -> dict[date, float]:
    """Return jump on the first trading day a filing is public, from the YoY change in earnings."""
    by_end = {p.end: p for p in periods}
    out = {}
    for f in filings:
        p = by_end.get(f.period_end)
        prior = by_end.get(_shift_year(f.period_end, -1))
        if not p or not prior or f.form.endswith("/A"):
            continue
        surprise = (p.net_income - prior.net_income) / p.assets
        public = f.accepted_at_et.date()
        day = next_trading_day(public, include_same=f.accepted_at_et.time() < time(16, 0))
        out[day] = float(np.clip(8.0 * surprise, -0.15, 0.15))
    return out


def write_sec(
    lake: Lake, companies: list[Company], filings: list[Filing], facts: list[Fact]
) -> None:
    tickers = {}
    for i, c in enumerate(c for c in companies if c.list_end >= END):
        tickers[str(i)] = {"cik_str": c.cik, "ticker": c.ticker, "title": c.name}
    write_raw(
        lake,
        "sec",
        "company_tickers",
        "company_tickers.json",
        json.dumps(tickers).encode(),
        BATCH_1,
    )

    # Batch 1 is the bulk zip as of 2025-01-02. Batch 2 adds one late amendment
    # for FX05, so the MERGE into silver has exactly one new filing to insert.
    def zip_bytes(extra: list[Fact]) -> bytes:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
            for c in companies:
                for cik in [c.cik] + ([c.predecessor_cik] if c.predecessor_cik else []):
                    doc = companyfacts_json(
                        c, cik, facts + [f for f in extra if f.filing.cik == cik]
                    )
                    zf.writestr(f"CIK{cik:010d}.json", json.dumps(doc))
        return buf.getvalue()

    write_raw(lake, "sec", "companyfacts", "companyfacts.zip", zip_bytes([]), BATCH_1)
    late_amendment = late_fx05_amendment(filings, facts)
    write_raw(lake, "sec", "companyfacts", "companyfacts.zip", zip_bytes(late_amendment), BATCH_2)
    filings = [*filings, late_amendment[0].filing]

    for c in companies:
        if not c.in_universe:
            continue
        for cik in [c.cik] + ([c.predecessor_cik] if c.predecessor_cik else []):
            doc, extra = submissions_json(c, cik, filings, split_pages=c.ticker == "FX01")
            write_raw(
                lake, "sec", "submissions", f"CIK{cik:010d}.json", json.dumps(doc).encode(), BATCH_1
            )
            if extra:
                name = doc["filings"]["files"][0]["name"]
                write_raw(lake, "sec", "submissions", name, json.dumps(extra).encode(), BATCH_1)


def late_fx05_amendment(filings: list[Filing], facts: list[Fact]) -> list[Fact]:
    original = next(
        f for f in filings if f.cik == 9000005 and f.form == "10-K" and f.fiscal_year == 2023
    )
    amendment = Filing(
        original.cik,
        f"{original.cik:010d}-25-000001",
        "10-K/A",
        2023,
        "FY",
        original.period_end,
        datetime(2025, 1, 2, 16, 45),
        date(2025, 1, 2),
    )
    return [
        Fact(f.taxonomy, f.concept, f.unit, f.start, f.end, float(round(f.value * 0.97)), amendment)
        for f in facts
        if f.filing is original and f.concept == "NetIncomeLoss" and f.end == original.period_end
    ]


def write_tiingo(lake: Lake, companies: list[Company], prices: dict[str, pd.DataFrame]) -> None:
    lines = ["ticker,exchange,assetType,priceCurrency,startDate,endDate"]
    for c in companies:
        if not c.in_universe:
            continue
        ticker = c.tiingo_ticker or c.ticker
        exchange = "PINK" if c.ticker == "BKRP" else c.exchange
        lines.append(f"{ticker},{exchange},Stock,USD,{c.list_start},{c.list_end}")
    # RECY was reissued to an unrelated company in 2022.
    lines.append("RECY,NASDAQ,Stock,USD,2022-01-03,2024-12-31")
    # A duplicate listing row, like the ones Tiingo has for TEL and OKE.
    lines.append("FX02,NYSE,Stock,USD,2017-01-03,2023-06-30")
    # The old ticker of a renamed company does not appear, like FB after the META rename.
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("supported_tickers.csv", "\n".join(lines) + "\n")
    write_raw(lake, "tiingo", "supported_tickers", "supported_tickers.zip", buf.getvalue(), BATCH_1)

    for ticker, df in prices.items():
        write_raw(lake, "tiingo", "prices", f"{ticker}.json", tiingo_json(df), BATCH_1)
    # Re-downloads of three tickers on the next day: same history. Silver must not duplicate them.
    for ticker in ("FX01", "FX02", "FX03"):
        write_raw(lake, "tiingo", "prices", f"{ticker}.json", tiingo_json(prices[ticker]), BATCH_2)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--out", default="data_fixture", type=Path)
    args = parser.parse_args()
    build(args.out.resolve())


if __name__ == "__main__":
    main()
