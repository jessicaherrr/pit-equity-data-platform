"""Profile Tiingo's supported-tickers list: how much delisted history does it have?

Needs no API key; the list is public. Prints the numbers that go into
docs/findings.md (survivorship section).

Usage: python -m ingestion.profile_tiingo
"""

import itertools
import logging
from collections import Counter
from datetime import UTC, datetime

from common.lake import Lake
from common.settings import load_config
from common.universe import load_universe
from ingestion.http import make_session
from ingestion.tiingo import (
    ACTIVE_TOLERANCE_DAYS,
    Listing,
    classify_coverage,
    fetch_supported_tickers,
    parse_supported_tickers,
)

US_EXCHANGES = {"NYSE", "NASDAQ", "NYSE ARCA", "NYSE MKT", "AMEX", "BATS"}
OTC_EXCHANGES = {"PINK", "OTCMKTS", "OTCBB", "OTCGREY", "OTCQB", "OTCQX", "EXPM"}


def profile(listings: list[Listing]) -> dict[str, int | str]:
    as_of = max(x.end for x in listings if x.end)
    stocks = [x for x in listings if x.asset_type == "Stock" and x.start and x.end]
    us = [x for x in stocks if x.exchange in US_EXCHANGES]
    ended = [x for x in us if (as_of - x.end).days > ACTIVE_TOLERANCE_DAYS]
    ended_since_2011 = [x for x in ended if x.end.year >= 2011]

    rows_per_ticker = Counter(x.ticker for x in us)
    reused = 0
    for ticker, n in rows_per_ticker.items():
        if n < 2:
            continue
        rows = sorted((x for x in us if x.ticker == ticker), key=lambda x: x.start)
        if any(b.start > a.end for a, b in itertools.pairwise(rows)):
            reused += 1

    otc_with_q = [
        x
        for x in stocks
        if x.exchange in OTC_EXCHANGES and x.ticker.endswith("Q") and x.start.year < 2015
    ]
    return {
        "file_as_of": as_of.isoformat(),
        "rows": len(listings),
        "us_exchange_stock_listings": len(us),
        "us_listings_ended": len(ended),
        "us_listings_ended_since_2011": len(ended_since_2011),
        "us_tickers_reissued_to_new_company": reused,
        "otc_q_tickers_with_pre_2015_history": len(otc_with_q),
    }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    cfg = load_config("sources")["tiingo"]
    zip_path = fetch_supported_tickers(
        Lake.from_env(),
        make_session("pit-equity-data-platform/0.1"),
        cfg["supported_tickers_url"],
        datetime.now(UTC),
    )
    listings = parse_supported_tickers(zip_path.read_bytes())
    for key, value in profile(listings).items():
        print(f"{key:45s} {value}")

    as_of = max(x.end for x in listings if x.end)
    coverage = [classify_coverage(s, listings, as_of) for s in load_universe().securities]
    print()
    for status, n in sorted(Counter(c.status for c in coverage).items()):
        print(f"universe coverage {status:27s} {n}")
    for c in coverage:
        if c.status != "ok":
            print(f"  {c.ticker:6s} {c.status:9s} {c.detail}")


if __name__ == "__main__":
    main()
