"""SEC EDGAR client.

Downloads, into the raw zone:
  sec/company_tickers   company_tickers.json, current ticker -> CIK map
  sec/companyfacts      companyfacts.zip, every XBRL fact for every filer (~1.3 GB)
  sec/submissions       CIK##########.json per universe company, plus the extra
                        history pages each one points to (CIK##########-submissions-001.json)

SEC asks for a descriptive User-Agent with a contact email and at most 10
requests per second. Both are enforced here.

Usage:
  python -m ingestion.edgar                 # everything
  python -m ingestion.edgar --skip-bulk     # submissions and tickers only
"""

import argparse
import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import requests

from common.lake import Lake
from common.raw_zone import find_cached, write_raw, write_raw_stream
from common.settings import load_config, require_env
from common.universe import all_ciks, load_universe, resolve_ciks
from ingestion.http import RateLimiter, Window, make_session

log = logging.getLogger(__name__)
SOURCE = "sec"


class EdgarClient:
    def __init__(
        self,
        lake: Lake,
        session: requests.Session,
        limiter: RateLimiter,
        cfg: dict[str, Any],
        ingested_at: datetime,
    ) -> None:
        self.lake = lake
        self.session = session
        self.limiter = limiter
        self.cfg = cfg
        self.ingested_at = ingested_at
        self.max_age = timedelta(days=cfg["cache_max_age_days"])

    def company_tickers(self) -> Path:
        return self._fetch_small(
            "company_tickers", "company_tickers.json", self.cfg["company_tickers_url"]
        )

    def companyfacts_zip(self) -> Path:
        cached = find_cached(self.lake, SOURCE, "companyfacts", "companyfacts.zip", self.max_age)
        if cached:
            log.info("companyfacts.zip: using cached copy from %s", cached.ingested_at)
            return cached.path
        self.limiter.acquire()
        log.info("companyfacts.zip: downloading (about 1.3 GB)")
        with self.session.get(self.cfg["companyfacts_zip_url"], stream=True, timeout=120) as resp:
            resp.raise_for_status()
            return write_raw_stream(
                self.lake,
                SOURCE,
                "companyfacts",
                "companyfacts.zip",
                resp.iter_content(chunk_size=8 * 1024 * 1024),
                self.ingested_at,
            )

    def submissions(self, cik: int) -> list[Path]:
        """Main submissions file plus every older page it references."""
        main_name = f"CIK{cik:010d}.json"
        main = self._fetch_small(
            "submissions", main_name, f"{self.cfg['submissions_base_url']}/{main_name}"
        )
        paths = [main]
        # Large filers have more than ~1,000 filings; the rest are in extra files.
        for extra in json.loads(main.read_bytes())["filings"].get("files", []):
            name = extra["name"]
            paths.append(
                self._fetch_small("submissions", name, f"{self.cfg['submissions_base_url']}/{name}")
            )
        return paths

    def _fetch_small(self, dataset: str, filename: str, url: str) -> Path:
        cached = find_cached(self.lake, SOURCE, dataset, filename, self.max_age)
        if cached:
            return cached.path
        self.limiter.acquire()
        resp = self.session.get(url, timeout=60)
        resp.raise_for_status()
        return write_raw(self.lake, SOURCE, dataset, filename, resp.content, self.ingested_at)


def build_client(lake: Lake, ingested_at: datetime) -> EdgarClient:
    cfg = load_config("sources")["edgar"]
    session = make_session(require_env(cfg["user_agent_env"]))
    limiter = RateLimiter([Window(cfg["max_requests_per_second"], 1.0)])
    return EdgarClient(lake, session, limiter, cfg, ingested_at)


def run(skip_bulk: bool = False) -> None:
    lake = Lake.from_env()
    client = build_client(lake, datetime.now(UTC))
    universe = load_universe()

    tickers_path = client.company_tickers()
    resolved = resolve_ciks(universe, json.loads(tickers_path.read_bytes()))
    missing = sorted(t for t, cik in resolved.items() if cik is None)
    if missing:
        log.warning("no CIK for %d tickers, they get no fundamentals: %s", len(missing), missing)

    ciks = all_ciks(universe, resolved)
    for i, cik in enumerate(ciks, 1):
        client.submissions(cik)
        if i % 50 == 0:
            log.info("submissions: %d/%d", i, len(ciks))

    if not skip_bulk:
        client.companyfacts_zip()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--skip-bulk", action="store_true", help="skip the 1.3 GB companyfacts.zip")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run(skip_bulk=args.skip_bulk)


if __name__ == "__main__":
    main()
