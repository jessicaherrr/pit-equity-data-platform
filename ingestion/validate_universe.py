"""Check hand-typed CIKs in universe.yml against EDGAR.

For every security with a CIK in the config (delisted names and predecessor
CIKs) this prints the EDGAR entity name, the tickers EDGAR lists, and former
names. A wrong CIK shows up as an unrelated company name. Run it after
`python -m ingestion.edgar --skip-bulk`, which downloads the submissions files.

Usage: python -m ingestion.validate_universe
"""

import json
import sys

from common.lake import Lake
from common.raw_zone import list_raw
from common.universe import load_universe


def main() -> None:
    lake = Lake.from_env()
    universe = load_universe()
    submissions = {
        f.path.name: f for f in list_raw(lake, "sec", "submissions", "CIK??????????.json")
    }

    checks = [(s.ticker, s.cik) for s in universe.securities if s.cik]
    checks += [(s.ticker, int(p.value)) for s in universe.securities for p in s.previous_ciks]

    missing = 0
    for ticker, cik in checks:
        raw = submissions.get(f"CIK{cik:010d}.json")
        if raw is None:
            print(f"{ticker:6s} {cik:>8d}  NOT DOWNLOADED")
            missing += 1
            continue
        doc = json.loads(raw.path.read_bytes())
        former = ", ".join(f["name"] for f in doc.get("formerNames", [])[:2])
        tickers = ",".join(doc.get("tickers", [])) or "-"
        print(
            f"{ticker:6s} {cik:>8d}  {doc['name'][:40]:40s} tickers={tickers:12s} former={former}"
        )

    if missing:
        sys.exit(f"{missing} CIK(s) have no submissions file; run ingestion.edgar first")


if __name__ == "__main__":
    main()
