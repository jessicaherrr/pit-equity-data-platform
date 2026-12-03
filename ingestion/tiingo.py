"""Tiingo end-of-day price client.

Raw files:
  tiingo/supported_tickers/supported_tickers.zip   public list of every ticker Tiingo covers
  tiingo/prices/{TICKER}.json                      full daily history: raw OHLCV, adjusted
                                                   OHLCV, divCash, splitFactor

Before spending a request on a ticker I check it against the supported-tickers
list. Tiingo serves delisted history only for tickers that have not been
reissued to another company, so a delisted security whose ticker is in use
again would silently return the new company's prices. Those are skipped and
recorded as a coverage gap instead.

The free tier allows 50 requests an hour. By default a run stops cleanly when
the hourly budget is used up; everything downloaded so far stays cached, and
the next run continues where this one stopped. --wait sleeps through the limit
instead.

Usage:
  python -m ingestion.tiingo            # download until the budget runs out
  python -m ingestion.tiingo --wait     # keep going, sleeping when rate limited
"""

import argparse
import csv
import io
import itertools
import logging
import zipfile
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import requests

from common.lake import Lake
from common.raw_zone import find_cached, write_raw
from common.settings import load_config, require_env
from common.universe import Security, load_universe
from ingestion.http import BudgetExhaustedError, RateLimiter, Window, make_session

log = logging.getLogger(__name__)
SOURCE = "tiingo"
# A listing whose endDate is within this many days of the newest endDate in
# the file is treated as still trading (the file is rebuilt daily, but not
# every ticker's endDate moves every day).
ACTIVE_TOLERANCE_DAYS = 7


@dataclass(frozen=True)
class Listing:
    ticker: str
    exchange: str
    asset_type: str
    start: date | None
    end: date | None


@dataclass(frozen=True)
class Coverage:
    ticker: str
    tiingo_ticker: str
    status: str  # ok | ended | missing | recycled
    download: bool
    exchange: str | None
    listing_start: date | None
    listing_end: date | None
    detail: str


def parse_supported_tickers(zip_bytes: bytes) -> list[Listing]:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        name = next(n for n in zf.namelist() if n.endswith(".csv"))
        text = zf.read(name).decode("utf-8")
    listings = []
    for row in csv.DictReader(io.StringIO(text)):
        listings.append(
            Listing(
                ticker=row["ticker"],
                exchange=row["exchange"],
                asset_type=row["assetType"],
                start=_date_or_none(row["startDate"]),
                end=_date_or_none(row["endDate"]),
            )
        )
    return listings


def classify_coverage(security: Security, listings: list[Listing], as_of: date) -> Coverage:
    """Decide whether Tiingo can give me the right price history for a security.

    `listings` are all rows of the supported-tickers file; `as_of` is the newest
    endDate in that file, i.e. the last day Tiingo has data for.
    """
    rows = sorted(
        (
            x
            for x in listings
            if x.ticker == security.tiingo_ticker and x.asset_type == "Stock" and x.start
        ),
        key=lambda x: x.start,
    )

    # Tiingo sometimes lists the same listing twice with different end dates
    # (TEL, DD). The row that runs longest is the one the price endpoint serves.
    newest = max(rows, key=lambda x: (x.end or date.max, x.start)) if rows else None

    def result(
        status: str, download: bool, detail: str, listing: Listing | None = newest
    ) -> Coverage:
        return Coverage(
            security.ticker,
            security.tiingo_ticker,
            status,
            download,
            listing.exchange if listing else None,
            listing.start if listing else None,
            listing.end if listing else None,
            detail,
        )

    if newest is None:
        return result("missing", False, "ticker not in supported_tickers")

    still_trading = newest.end is not None and (as_of - newest.end).days <= ACTIVE_TOLERANCE_DAYS
    # Two listings that do not overlap in time mean the ticker was reissued.
    reissued = any(
        later.start and earlier.end and later.start > earlier.end
        for earlier, later in itertools.pairwise(rows)
    )

    if security.status == "delisted" and reissued:
        # Report the listing that belonged to this security, not the new owner's.
        own = max((x for x in rows if x.end and x.end < newest.start), key=lambda x: x.end)
        return result(
            "recycled",
            False,
            f"ticker reissued on {newest.start}; Tiingo would return the new company's prices",
            own,
        )
    if security.status == "active" and not still_trading:
        return result("ended", True, f"expected active but Tiingo history ends {newest.end}")
    return result("ok", True, "")


def fetch_supported_tickers(
    lake: Lake, session: requests.Session, url: str, ingested_at: datetime
) -> Path:
    """Public file on Tiingo's media host. It does not count against the API budget."""
    cached = find_cached(
        lake, SOURCE, "supported_tickers", "supported_tickers.zip", timedelta(days=1)
    )
    if cached:
        return cached.path
    resp = session.get(url, timeout=120)
    resp.raise_for_status()
    return write_raw(
        lake, SOURCE, "supported_tickers", "supported_tickers.zip", resp.content, ingested_at
    )


class TiingoClient:
    def __init__(
        self,
        lake: Lake,
        session: requests.Session,
        limiter: RateLimiter,
        cfg: dict[str, Any],
        api_key: str,
        ingested_at: datetime,
        max_wait_seconds: float,
    ) -> None:
        self.lake = lake
        self.session = session
        self.limiter = limiter
        self.cfg = cfg
        self.api_key = api_key
        self.ingested_at = ingested_at
        self.max_age = timedelta(days=cfg["cache_max_age_days"])
        self.max_wait_seconds = max_wait_seconds

    def prices(self, tiingo_ticker: str, start: date, history_is_final: bool) -> Path | None:
        """Full daily history for one ticker, or None if Tiingo does not know it."""
        name = f"{tiingo_ticker}.json"
        cached = find_cached(
            self.lake, SOURCE, "prices", name, None if history_is_final else self.max_age
        )
        if cached:
            return cached.path
        self.limiter.acquire(max_wait=self.max_wait_seconds)
        resp = self.session.get(
            f"{self.cfg['base_url']}/tiingo/daily/{tiingo_ticker}/prices",
            params={"startDate": start.isoformat(), "resampleFreq": "daily", "format": "json"},
            # Token in a header rather than the query string, so it never shows up in logged URLs.
            headers={"Authorization": f"Token {self.api_key}", "Content-Type": "application/json"},
            timeout=60,
        )
        if resp.status_code == 404:
            log.warning("%s: Tiingo returned 404", tiingo_ticker)
            return None
        resp.raise_for_status()
        return write_raw(self.lake, SOURCE, "prices", name, resp.content, self.ingested_at)


def write_coverage_report(lake: Lake, rows: list[Coverage]) -> Path:
    path = lake.root / "reports" / "tiingo_coverage.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(asdict(rows[0])))
        writer.writeheader()
        writer.writerows(asdict(r) for r in rows)
    return path


def run(wait: bool) -> None:
    cfg = load_config("sources")["tiingo"]
    lake = Lake.from_env()
    universe = load_universe()
    state = lake.root / "_state" / "tiingo_requests.json"
    client = TiingoClient(
        lake,
        make_session("pit-equity-data-platform/0.1"),
        RateLimiter(
            [
                Window(cfg["max_requests_per_hour"], 3600),
                Window(cfg["max_requests_per_day"], 86400),
            ],
            state_file=state,
        ),
        cfg,
        require_env(cfg["api_key_env"]),
        datetime.now(UTC),
        max_wait_seconds=float("inf") if wait else 0,
    )

    zip_path = fetch_supported_tickers(
        lake, client.session, cfg["supported_tickers_url"], client.ingested_at
    )
    listings = parse_supported_tickers(zip_path.read_bytes())
    as_of = max(x.end for x in listings if x.end)
    coverage = [classify_coverage(s, listings, as_of) for s in universe.securities]
    report = write_coverage_report(lake, coverage)
    skipped = [c for c in coverage if not c.download]
    log.info("coverage report: %s (%d skipped)", report, len(skipped))
    for c in skipped:
        log.warning("skip %s: %s %s", c.ticker, c.status, c.detail)

    todo = [c for c in coverage if c.download]
    try:
        for i, c in enumerate(todo, 1):
            final = (
                c.listing_end is not None and (as_of - c.listing_end).days > ACTIVE_TOLERANCE_DAYS
            )
            client.prices(c.tiingo_ticker, universe.price_start_date, history_is_final=final)
            if i % 25 == 0:
                log.info("prices: %d/%d", i, len(todo))
    except BudgetExhaustedError as exc:
        log.warning("%s. Stopped at %d/%d; rerun later to continue.", exc, i - 1, len(todo))


def _date_or_none(value: str) -> date | None:
    return date.fromisoformat(value) if value else None


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--wait", action="store_true", help="sleep through rate limits instead of stopping"
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run(wait=args.wait)


if __name__ == "__main__":
    main()
