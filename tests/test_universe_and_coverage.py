"""Universe config validation and Tiingo coverage classification."""

import io
import zipfile
from datetime import date
from pathlib import Path

import pytest

from common.settings import REPO_ROOT
from common.universe import Security, load_universe
from ingestion.tiingo import Listing, classify_coverage, parse_supported_tickers

AS_OF = date(2026, 12, 1)


def security(ticker: str, status: str = "active", tiingo_ticker: str | None = None) -> Security:
    return Security(ticker, tiingo_ticker or ticker, 1, status, None)


def stock(ticker: str, start: str, end: str | None, exchange: str = "NYSE") -> Listing:
    return Listing(
        ticker, exchange, "Stock", date.fromisoformat(start), end and date.fromisoformat(end)
    )


def test_active_and_trading_is_ok() -> None:
    c = classify_coverage(security("AAA"), [stock("AAA", "2000-01-03", "2026-12-01")], AS_OF)
    assert (c.status, c.download) == ("ok", True)


def test_active_name_whose_history_ended_is_flagged() -> None:
    c = classify_coverage(security("AAA"), [stock("AAA", "2000-01-03", "2025-06-30")], AS_OF)
    assert (c.status, c.download) == ("ended", True)


def test_delisted_ticker_reissued_to_another_company_is_not_downloaded() -> None:
    listings = [stock("APC", "1990-01-02", "2019-08-08"), stock("APC", "2026-02-12", "2026-12-01")]
    c = classify_coverage(security("APC", "delisted"), listings, AS_OF)
    assert (c.status, c.download) == ("recycled", False)
    # The coverage report describes the old company's listing, not the new one.
    assert c.listing_end == date(2019, 8, 8)


def test_duplicate_rows_use_the_longest_running_listing() -> None:
    listings = [stock("TEL", "2007-06-14", "2010-01-04"), stock("TEL", "2007-06-14", "2026-12-01")]
    c = classify_coverage(security("TEL"), listings, AS_OF)
    assert c.status == "ok" and c.listing_end == date(2026, 12, 1)


def test_bankrupt_name_found_under_its_otc_ticker() -> None:
    listings = [stock("SIVBQ", "1987-03-27", "2024-01-10", exchange="PINK")]
    c = classify_coverage(security("SIVB", "delisted", "SIVBQ"), listings, AS_OF)
    assert (c.status, c.download, c.exchange) == ("ok", True, "PINK")


def test_missing_ticker() -> None:
    c = classify_coverage(security("ZZZZ"), [stock("AAA", "2000-01-03", None)], AS_OF)
    assert (c.status, c.download) == ("missing", False)


def test_parse_supported_tickers_handles_blank_dates() -> None:
    csv = (
        "ticker,exchange,assetType,priceCurrency,startDate,endDate\n"
        "AAA,NYSE,Stock,USD,2000-01-03,2026-12-01\n"
        "BBB,NASDAQ,ETF,USD,,\n"
    )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zf:
        zf.writestr("supported_tickers.csv", csv)
    rows = parse_supported_tickers(buffer.getvalue())
    assert rows[0] == stock("AAA", "2000-01-03", "2026-12-01")
    assert rows[1].start is None and rows[1].asset_type == "ETF"


def write_universe(tmp_path: Path, body: str, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "universe.yml").write_text(
        "price_start_date: 2011-01-01\nfeature_start_date: 2012-01-01\n" + body
    )
    monkeypatch.setenv("PIT_CONFIG_DIR", str(tmp_path))


def test_bare_on_ticker_is_rejected(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # YAML 1.1 reads ON as the boolean True.
    write_universe(tmp_path, "securities:\n  - {ticker: ON}\n", monkeypatch)
    with pytest.raises(TypeError, match="quote it"):
        load_universe()


def test_delisted_needs_cik(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_universe(tmp_path, "securities:\n  - {ticker: OLD, status: delisted}\n", monkeypatch)
    with pytest.raises(ValueError, match="explicit cik"):
        load_universe()


def test_duplicate_tickers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_universe(tmp_path, "securities:\n  - {ticker: AAA}\n  - {ticker: AAA}\n", monkeypatch)
    with pytest.raises(ValueError, match="duplicate"):
        load_universe()


def test_real_universe_loads(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PIT_CONFIG_DIR", str(REPO_ROOT / "config"))
    universe = load_universe()
    assert 300 <= len(universe.securities) <= 500
    assert len(universe.tick_symbols) == 50
    assert "ON" in universe.by_ticker()
