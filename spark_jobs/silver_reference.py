"""Silver: security master, ticker history and CIK history.

Inputs are small (a few hundred securities), so this job builds them on the
driver from universe.yml plus the latest bronze copy of SEC's ticker map,
SEC company metadata and Tiingo's listing file, then writes Delta tables so
every silver table lives in the same place.

silver/security_master        one row per security
silver/ticker_history         one row per (security, ticker, validity window)
silver/security_cik_history   one row per (security, CIK, validity window)

security_id is "S" + the security's current CIK, zero padded. A CIK is the
most stable public identifier for a US issuer; tickers get renamed and
reissued. Two limits I accept: the universe holds one share class per issuer
(enforced by a dbt uniqueness test), and if a company's CIK ever changes, the
ID follows the current CIK and the old one goes into security_cik_history.

Validity windows are half-open: valid_from <= day < valid_to.
"""

from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.lake import Lake
from common.universe import Security, load_universe, resolve_ciks
from ingestion.tiingo import ACTIVE_TOLERANCE_DAYS, Coverage, Listing, classify_coverage
from spark_jobs.io import latest_batch, overwrite, read_delta

OPEN_END = date(9999, 12, 31)
BEGINNING = date(1900, 1, 1)
OTC_EXCHANGES = {"PINK", "OTCMKTS", "OTCBB", "OTCGREY", "OTCQB", "OTCQX", "EXPM"}

MASTER_SCHEMA = """
    security_id string, ticker string, tiingo_ticker string, cik long, company_name string,
    sic string, sic_description string, config_status string, delisting_reason string,
    coverage_status string, coverage_detail string, listing_exchange string,
    listing_start date, listing_end date, is_delisted boolean, is_otc boolean
"""


def security_id(cik: int | None, ticker: str) -> str:
    # Unresolved CIK: keep the security (it can still have prices) under a ticker-based ID.
    return f"S{cik:010d}" if cik else f"T_{ticker}"


def ticker_rows(sid: str, s: Security, cov: Coverage, is_delisted: bool) -> list[tuple]:
    start = cov.listing_start or BEGINNING
    end = cov.listing_end + timedelta(days=1) if is_delisted and cov.listing_end else OPEN_END
    changes = sorted(s.previous_tickers, key=lambda c: c.replaced_on)
    rows, valid_from = [], start
    for change in changes:
        rows.append((sid, change.value, valid_from, change.replaced_on, "config"))
        valid_from = change.replaced_on
    rows.append((sid, s.ticker, valid_from, end, "config" if changes else "tiingo_listing"))
    return rows


def cik_rows(sid: str, s: Security, current_cik: int | None) -> list[tuple]:
    if current_cik is None:
        return []
    rows, valid_from = [], BEGINNING
    for change in sorted(s.previous_ciks, key=lambda c: c.replaced_on):
        rows.append((sid, int(change.value), valid_from, change.replaced_on))
        valid_from = change.replaced_on
    rows.append((sid, current_cik, valid_from, OPEN_END))
    return rows


def run(spark: SparkSession, lake: Lake) -> dict[str, int]:
    universe = load_universe()

    tickers = latest_batch(read_delta(spark, lake.bronze("sec_company_tickers")), []).collect()
    resolved = resolve_ciks(
        universe, {str(i): {"cik_str": r.cik, "ticker": r.ticker} for i, r in enumerate(tickers)}
    )

    listing_rows = latest_batch(
        read_delta(spark, lake.bronze("tiingo_supported_tickers")), []
    ).collect()
    listings = [
        Listing(r.ticker, r.exchange, r.asset_type, r.start_date, r.end_date) for r in listing_rows
    ]
    as_of = max(x.end for x in listings if x.end)

    companies = {
        r.cik: r
        for r in latest_batch(read_delta(spark, lake.bronze("sec_companies")), ["cik"]).collect()
    }

    master, tickers_hist, ciks_hist = [], [], []
    for s in universe.securities:
        cik = resolved[s.ticker]
        sid = security_id(cik, s.ticker)
        cov = classify_coverage(s, listings, as_of)
        ended = (
            cov.listing_end is not None and (as_of - cov.listing_end).days > ACTIVE_TOLERANCE_DAYS
        )
        is_otc = cov.exchange in OTC_EXCHANGES
        is_delisted = (
            ended or is_otc or (cov.status in ("missing", "recycled") and s.status == "delisted")
        )
        company = companies.get(cik)
        master.append(
            (
                sid,
                s.ticker,
                s.tiingo_ticker,
                cik,
                company.name if company else None,
                company.sic if company else None,
                company.sic_description if company else None,
                s.status,
                s.reason,
                cov.status,
                cov.detail,
                cov.exchange,
                cov.listing_start,
                cov.listing_end,
                is_delisted,
                is_otc,
            )
        )
        tickers_hist += ticker_rows(sid, s, cov, is_delisted)
        ciks_hist += cik_rows(sid, s, cik)

    overwrite(spark.createDataFrame(master, MASTER_SCHEMA), lake.silver("security_master"))
    overwrite(
        spark.createDataFrame(
            tickers_hist,
            "security_id string, ticker string, valid_from date, valid_to date, source string",
        ),
        lake.silver("ticker_history"),
    )
    overwrite(
        spark.createDataFrame(
            ciks_hist, "security_id string, cik long, valid_from date, valid_to date"
        ),
        lake.silver("security_cik_history"),
    )
    return {"securities": len(master), "ticker_rows": len(tickers_hist), "cik_rows": len(ciks_hist)}


def ticker_as_of(
    df: DataFrame, ticker_history: DataFrame, symbol_col: str, date_col: str
) -> DataFrame:
    """Attach security_id to rows keyed by (ticker, date) using the ticker valid on that date.

    The ticker-history table is tiny, so it is broadcast; the range condition
    is then checked locally on each executor.
    """
    th = F.broadcast(ticker_history.select("security_id", "ticker", "valid_from", "valid_to"))
    joined = df.join(
        th,
        (df[symbol_col] == th["ticker"])
        & (df[date_col] >= th["valid_from"])
        & (df[date_col] < th["valid_to"]),
        "left",
    )
    return joined.drop("ticker", "valid_from", "valid_to")
