"""Typed view of config/universe.yml."""

from dataclasses import dataclass, field
from datetime import date
from typing import Any

from common.settings import load_config


@dataclass(frozen=True)
class IdentifierChange:
    value: str
    replaced_on: date


@dataclass(frozen=True)
class Security:
    ticker: str
    tiingo_ticker: str
    cik: int | None
    status: str
    reason: str | None
    previous_tickers: list[IdentifierChange] = field(default_factory=list)
    previous_ciks: list[IdentifierChange] = field(default_factory=list)


@dataclass(frozen=True)
class Universe:
    price_start_date: date
    feature_start_date: date
    securities: list[Security]
    tick_symbols: list[str]

    def by_ticker(self) -> dict[str, Security]:
        return {s.ticker: s for s in self.securities}


def load_universe() -> Universe:
    raw = load_config("universe")
    securities = [_parse_security(entry) for entry in raw["securities"]]

    tickers = [s.ticker for s in securities]
    duplicates = sorted({t for t in tickers if tickers.count(t) > 1})
    if duplicates:
        raise ValueError(f"duplicate tickers in universe: {duplicates}")

    unknown_tick_symbols = sorted(set(raw.get("tick_symbols", [])) - set(tickers))
    if unknown_tick_symbols:
        raise ValueError(f"tick_symbols not in universe: {unknown_tick_symbols}")

    return Universe(
        price_start_date=raw["price_start_date"],
        feature_start_date=raw["feature_start_date"],
        securities=securities,
        tick_symbols=list(raw.get("tick_symbols", [])),
    )


def _parse_security(entry: dict[str, Any]) -> Security:
    ticker = entry["ticker"]
    # YAML 1.1 turns bare ON, NO, Y into booleans. Fail loudly instead of
    # silently downloading a ticker called "True".
    if not isinstance(ticker, str):
        raise TypeError(f"ticker {ticker!r} is not a string; quote it in universe.yml")
    status = entry.get("status", "active")
    if status not in ("active", "delisted"):
        raise ValueError(f"{ticker}: unknown status {status!r}")
    if status == "delisted" and "cik" not in entry:
        raise ValueError(f"{ticker}: delisted securities need an explicit cik")
    return Security(
        ticker=ticker,
        tiingo_ticker=entry.get("tiingo_ticker", ticker),
        cik=entry.get("cik"),
        status=status,
        reason=entry.get("reason"),
        previous_tickers=[
            IdentifierChange(str(p["ticker"]), p["replaced_on"])
            for p in entry.get("previous_tickers", [])
        ],
        previous_ciks=[
            IdentifierChange(str(p["cik"]), p["replaced_on"])
            for p in entry.get("previous_ciks", [])
        ],
    )


def resolve_ciks(universe: Universe, company_tickers: dict[str, Any]) -> dict[str, int | None]:
    """Current CIK per universe ticker.

    `company_tickers` is SEC's company_tickers.json ({"0": {"cik_str", "ticker", "title"}}).
    It only lists companies that file today, so delisted names rely on the CIK
    in the config. A config CIK always wins over the lookup.
    """
    by_ticker = {row["ticker"].upper(): int(row["cik_str"]) for row in company_tickers.values()}
    return {s.ticker: s.cik or by_ticker.get(s.ticker.upper()) for s in universe.securities}


def all_ciks(universe: Universe, resolved: dict[str, int | None]) -> list[int]:
    """Every CIK whose filings the universe needs, predecessors included."""
    ciks = {c for c in resolved.values() if c}
    for s in universe.securities:
        ciks.update(int(p.value) for p in s.previous_ciks)
    return sorted(ciks)
