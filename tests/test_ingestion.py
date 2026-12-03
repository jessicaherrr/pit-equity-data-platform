"""Rate limiting and the HTTP clients, against mocked endpoints. No network."""

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
import requests
import requests_mock

from common.lake import Lake
from common.raw_zone import write_raw
from ingestion.edgar import EdgarClient
from ingestion.fred import FredClient
from ingestion.http import BudgetExhaustedError, RateLimiter, Window, make_session
from ingestion.tiingo import TiingoClient

NOW = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)


class FakeClock:
    def __init__(self) -> None:
        self.t = 1_000_000.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.t += seconds


def limiter(windows: list[Window], clock: FakeClock, state: Path | None = None) -> RateLimiter:
    return RateLimiter(windows, state_file=state, clock=clock, sleep=clock.sleep)


def test_rate_limiter_sleeps_once_the_window_is_full() -> None:
    clock = FakeClock()
    rl = limiter([Window(8, 1.0)], clock)
    for _ in range(8):
        rl.acquire()
    assert clock.slept == []
    rl.acquire()
    assert clock.slept == [pytest.approx(1.0)]


def test_rate_limiter_enforces_every_window() -> None:
    clock = FakeClock()
    rl = limiter([Window(2, 60), Window(3, 3600)], clock)
    rl.acquire()
    rl.acquire()
    rl.acquire()  # third request: the per-minute window makes it wait 60s
    assert clock.slept == [pytest.approx(60)]
    with pytest.raises(BudgetExhaustedError):
        rl.acquire(max_wait=600)  # fourth: the hourly window would need ~58 more minutes


def test_rate_limiter_state_survives_restarts(tmp_path: Path) -> None:
    clock = FakeClock()
    state = tmp_path / "state.json"
    first_run = limiter([Window(2, 3600)], clock, state)
    first_run.acquire()
    first_run.acquire()
    second_run = limiter([Window(2, 3600)], clock, state)
    with pytest.raises(BudgetExhaustedError):
        second_run.acquire(max_wait=0)


def edgar_cfg() -> dict:
    return {
        "cache_max_age_days": 7,
        "company_tickers_url": "https://www.sec.gov/files/company_tickers.json",
        "submissions_base_url": "https://data.sec.gov/submissions",
        "companyfacts_zip_url": "https://www.sec.gov/companyfacts.zip",
    }


def test_edgar_sends_user_agent_and_follows_extra_submission_pages(tmp_path: Path) -> None:
    session = make_session("Test Person test@example.com")
    client = EdgarClient(Lake(tmp_path), session, RateLimiter([Window(8, 1.0)]), edgar_cfg(), NOW)
    main = {"filings": {"recent": {}, "files": [{"name": "CIK0000000042-submissions-001.json"}]}}
    with requests_mock.Mocker() as m:
        m.get("https://data.sec.gov/submissions/CIK0000000042.json", json=main)
        m.get("https://data.sec.gov/submissions/CIK0000000042-submissions-001.json", json={})
        paths = client.submissions(42)
        assert m.request_history[0].headers["User-Agent"] == "Test Person test@example.com"
    assert [p.name for p in paths] == [
        "CIK0000000042.json",
        "CIK0000000042-submissions-001.json",
    ]

    # Second call within the cache window makes no request at all.
    with requests_mock.Mocker() as m:
        client.submissions(42)
        assert m.call_count == 0


def fred_cfg() -> dict:
    return {"base_url": "https://api.stlouisfed.org/fred", "page_limit": 2, "cache_max_age_days": 7}


def fred_page(count: int) -> dict:
    return {"count": count, "observations": []}


def test_fred_pages_through_vintages(tmp_path: Path) -> None:
    client = FredClient(
        Lake(tmp_path), requests.Session(), RateLimiter([Window(60, 60)]), fred_cfg(), "KEY", NOW
    )
    with requests_mock.Mocker() as m:
        m.get("https://api.stlouisfed.org/fred/series/observations", json=fred_page(5))
        paths = client.vintages("CPIAUCSL")
        offsets = [r.qs["offset"] for r in m.request_history]
        assert m.request_history[0].qs["realtime_end"] == ["9999-12-31"]
    assert offsets == [["0"], ["2"], ["4"]]
    assert [p.name for p in paths] == ["CPIAUCSL_p0.json", "CPIAUCSL_p1.json", "CPIAUCSL_p2.json"]


def test_fred_redownloads_when_a_cached_batch_is_incomplete(tmp_path: Path) -> None:
    lake = Lake(tmp_path)
    earlier = NOW - timedelta(days=1)
    # A run that died after page 0 of 3.
    write_raw(
        lake,
        "fred",
        "series_observations",
        "UNRATE_p0.json",
        json.dumps(fred_page(5)).encode(),
        earlier,
    )
    client = FredClient(
        lake, requests.Session(), RateLimiter([Window(60, 60)]), fred_cfg(), "KEY", NOW
    )
    with requests_mock.Mocker() as m:
        m.get("https://api.stlouisfed.org/fred/series/observations", json=fred_page(5))
        paths = client.vintages("UNRATE")
        assert m.call_count == 3
    assert len(paths) == 3


def test_fred_error_message_does_not_leak_the_key(tmp_path: Path) -> None:
    client = FredClient(
        Lake(tmp_path), requests.Session(), RateLimiter([Window(60, 60)]), fred_cfg(), "SECRET", NOW
    )
    with requests_mock.Mocker() as m:
        m.get(
            "https://api.stlouisfed.org/fred/series",
            status_code=400,
            text="Bad Request. Series does not exist.",
        )
        with pytest.raises(RuntimeError) as err:
            client.series_metadata("NOPE")
    assert "does not exist" in str(err.value)
    assert "SECRET" not in str(err.value)


def tiingo_client(tmp_path: Path, clock: FakeClock | None = None) -> TiingoClient:
    clock = clock or FakeClock()
    cfg = {"base_url": "https://api.tiingo.com", "cache_max_age_days": 30}
    return TiingoClient(
        Lake(tmp_path),
        requests.Session(),
        limiter([Window(45, 3600)], clock),
        cfg,
        "SECRET",
        NOW,
        max_wait_seconds=0,
    )


def test_tiingo_puts_the_key_in_a_header_and_caches_final_history(tmp_path: Path) -> None:
    client = tiingo_client(tmp_path)
    url = "https://api.tiingo.com/tiingo/daily/BKRPQ/prices"
    with requests_mock.Mocker() as m:
        m.get(url, json=[])
        client.prices("BKRPQ", date(2011, 1, 1), history_is_final=True)
        request = m.request_history[0]
        assert request.headers["Authorization"] == "Token SECRET"
        assert "SECRET" not in request.url

    later = tiingo_client(tmp_path)
    later.ingested_at = NOW + timedelta(days=400)
    with requests_mock.Mocker() as m:
        later.prices("BKRPQ", date(2011, 1, 1), history_is_final=True)
        assert m.call_count == 0


def test_tiingo_unknown_ticker_returns_none(tmp_path: Path) -> None:
    with requests_mock.Mocker() as m:
        m.get("https://api.tiingo.com/tiingo/daily/NOPE/prices", status_code=404)
        assert tiingo_client(tmp_path).prices("NOPE", date(2011, 1, 1), False) is None
