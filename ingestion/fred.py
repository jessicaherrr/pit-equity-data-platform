"""FRED / ALFRED client.

For each configured series I request the full real-time range
(realtime_start=1776-07-04, realtime_end=9999-12-31). ALFRED then returns
every vintage: one row per (observation date, real-time period) with the value
as it was published during that period. That history is what lets a backtest
on date D see CPI as it was known on D instead of today's revised number.

Raw files, one per page of up to 100,000 rows:
  fred/series_observations/{SERIES}_p{page}.json
  fred/series/{SERIES}.json                         series metadata

Usage: python -m ingestion.fred
"""

import json
import logging
import math
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import requests

from common.lake import Lake
from common.raw_zone import RawFile, find_cached, list_raw, write_raw
from common.settings import load_config, require_env
from ingestion.http import RateLimiter, Window, make_session

log = logging.getLogger(__name__)
SOURCE = "fred"
ALL_REALTIME = {"realtime_start": "1776-07-04", "realtime_end": "9999-12-31"}


class FredClient:
    def __init__(
        self,
        lake: Lake,
        session: requests.Session,
        limiter: RateLimiter,
        cfg: dict[str, Any],
        api_key: str,
        ingested_at: datetime,
    ) -> None:
        self.lake = lake
        self.session = session
        self.limiter = limiter
        self.cfg = cfg
        self.api_key = api_key
        self.ingested_at = ingested_at
        self.max_age = timedelta(days=cfg["cache_max_age_days"])

    def series_metadata(self, series_id: str) -> Path:
        name = f"{series_id}.json"
        cached = find_cached(self.lake, SOURCE, "series", name, self.max_age)
        if cached:
            return cached.path
        body = self._get("series", {"series_id": series_id})
        return write_raw(self.lake, SOURCE, "series", name, body, self.ingested_at)

    def vintages(self, series_id: str) -> list[Path]:
        """All pages of the full vintage history for one series."""
        limit = self.cfg["page_limit"]
        first = find_cached(
            self.lake, SOURCE, "series_observations", f"{series_id}_p0.json", self.max_age
        )
        if first:
            cached = _complete_batch(self.lake, series_id, first, limit)
            if cached:
                return cached
            log.warning("%s: cached download is missing pages, downloading again", series_id)

        paths, offset, page = [], 0, 0
        while True:
            body = self._get(
                "series/observations",
                {"series_id": series_id, "limit": limit, "offset": offset, **ALL_REALTIME},
            )
            paths.append(
                write_raw(
                    self.lake,
                    SOURCE,
                    "series_observations",
                    f"{series_id}_p{page}.json",
                    body,
                    self.ingested_at,
                )
            )
            count = json.loads(body)["count"]
            offset += limit
            page += 1
            if offset >= count:
                return paths

    def _get(self, endpoint: str, params: dict[str, Any]) -> bytes:
        self.limiter.acquire()
        resp = self.session.get(
            f"{self.cfg['base_url']}/{endpoint}",
            params={**params, "api_key": self.api_key, "file_type": "json"},
            timeout=60,
        )
        if resp.status_code == 400:
            # FRED explains bad requests in the body; surface that, not the URL with the key in it.
            raise RuntimeError(f"FRED rejected {endpoint} {params}: {resp.text[:300]}")
        resp.raise_for_status()
        return resp.content


def _complete_batch(lake: Lake, series_id: str, first: RawFile, limit: int) -> list[Path] | None:
    """Every page of the batch that `first` (page 0) belongs to, or None if a page is missing.

    A run that fails halfway leaves its first pages behind; page 0 records the
    total row count, which says how many pages a complete download has.
    """
    expected = math.ceil(json.loads(first.path.read_bytes())["count"] / limit) or 1
    pages = [
        f.path
        for f in list_raw(lake, SOURCE, "series_observations", f"{series_id}_p*.json")
        if f.ingested_at == first.ingested_at
    ]
    return (
        sorted(pages, key=lambda p: int(p.stem.rsplit("_p", 1)[1]))
        if len(pages) == expected
        else None
    )


def run() -> None:
    cfg = load_config("sources")["fred"]
    lake = Lake.from_env()
    client = FredClient(
        lake,
        make_session("pit-equity-data-platform/0.1"),
        RateLimiter([Window(cfg["max_requests_per_minute"], 60.0)]),
        cfg,
        require_env(cfg["api_key_env"]),
        datetime.now(UTC),
    )
    for series_id in cfg["series"]:
        client.series_metadata(series_id)
        pages = client.vintages(series_id)
        log.info("%s: %d page(s)", series_id, len(pages))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run()


if __name__ == "__main__":
    main()
