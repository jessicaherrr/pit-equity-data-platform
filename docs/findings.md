# Findings

This page is for what the platform finds in real data. Sections marked
**TO FILL** need the full real-data run (API keys, and about 10 hours for the
first Tiingo download on the free tier). The command that produces each
number is next to it. Fixture results are not findings: the fixture
companies are fictional and exist to test the pipeline.

Nothing here is a claim that any strategy makes money.

## Survivorship in the price source (measured 2026-12-02)

From Tiingo's public `supported_tickers.zip`, profiled with
`make profile-tiingo`:

| | count |
|---|---|
| rows in the file | 109,446 |
| US-exchange stock listings | 16,524 |
| of which ended | 8,750 |
| of which ended since 2011 | 8,655 |
| tickers reissued to a different company | 402 |
| OTC "Q" (bankruptcy) tickers with history before 2015 | 325 |

More than half of the US stock listings in the file have ended. A universe
built from today's listings misses all of them.

Four details shaped the ingestion code:

- **Renamed companies are stored under the new ticker only.** FB, SQ and UTX
  are absent; their full histories are under META, XYZ and RTX. FB itself was
  reissued in 2025 to an ETF on BATS, so a naive request for FB returns the
  wrong security.
- **Bankrupt companies move to their OTC ticker.** Silicon Valley Bank's history
  is under SIVBQ, Bed Bath & Beyond's under BBBYQ (also SHLDQ, ENDPQ, MNKKQ,
  WFTIQ, RADCQ). Requesting SIVB returns nothing.
- **Tickers get reissued.** 402 tickers in the file belong to a second company.
  In my universe, APC (Anadarko, acquired 2019; reissued 2026-02-12) and STI
  (SunTrust, merged 2019; reissued 2024-02-02) would return the new owner's
  prices under the old symbol. `classify_coverage` detects this from
  non-overlapping listings and skips them. They stay in the config, so the gap
  is reported instead of hidden.
- **The file has duplicates and oddities.** TEL, OKE and DD have two rows for
  the same listing with different end dates; the longest-running row is the
  one the price endpoint serves. MRNA's ticker belonged to another company
  until 2018. ANSS has an end date of 2026-11-19, which I have not explained.

## Universe coverage (measured 2026-12-02)

461 securities: 407 active, 54 delisted (44 acquired, 7 bankrupt, 3 whose
Tiingo history ends in 2026 for reasons I have not confirmed: WBD, CTRA, AVB).

| Tiingo coverage | securities |
|---|---|
| ok | 459 |
| recycled ticker, not downloaded | 2 (APC, STI) |

BK and EQR were in my first draft of the universe and are not in Tiingo's
file at all. EA, HOLX, WBD, CTRA and AVB were in the draft as active, but
their Tiingo history ends before the file date, so I moved them to delisted.

## Restatements, TO FILL

`select * from dq_restatements order by metric, period_type` after `make dbt-build`.

Questions to answer: what share of annual net income figures are changed
after first being reported? How large is the median change? Is revenue
restated more or less often than net income?

## Survivorship gap in backtests, TO FILL

`make research`, then `backtest_summary.csv` and the "survivorship gap" table it
prints. For each factor: annualized return and Sharpe on all names versus
survivors only.

Questions to answer: which factors does survivorship flatter? I expect
low-volatility and value to be flattered most, because bankrupt names tend to
be volatile and cheap before they fail.

## Look-ahead, TO FILL

`make research` prints the exposure table (`dq_lookahead_exposure`) and the
point-in-time vs naive comparison (`leakage_summary.csv`), and writes the chart
to `data/research/leakage_demo.png`. Copy it to `docs/img/leakage_demo.png` with
`python -m research.leakage_demo --publish docs/img/leakage_demo.png` and switch
the README image to it.

Questions to answer: what share of naive rows use a number before it was public,
and how many days early? How much does the naive table inflate the IC of
`earnings_change`, `earnings_yield` and `roa`?

## Macro revisions, TO FILL

`select * from dq_macro_revisions`. For each series: share of observations
revised after first release, median and maximum revision. PAYEMS and GDPC1
should be revised most, DGS10 and DGS2 never.

## Corporate action reconciliation, TO FILL

`select * from dq_adjustment_reconciliation where return_mismatch_rows > 0`.
Each row is a security where my split and dividend adjustment and Tiingo's
disagree on at least one day's return, with the dates. Each date is either a
vendor error or a bug of mine. Either way it is worth writing down.

## Factor ICs and the ML comparison, TO FILL

`factor_ic_summary.csv` and `ml_summary.csv` from `make research`. Report mean IC
with its Newey-West t-stat, and LightGBM versus the linear baseline out of
sample. A t-stat under 2 is not evidence of anything.

## Limitations I know about

- **The active universe is chosen with hindsight.** The 407 active names are
  today's large and mid caps. Adding 54 names that left the market reduces
  survivorship bias but does not remove it. A clean universe needs historical
  index membership, which is not free.
- **No delisting returns.** When a company goes bankrupt, free data ends at the
  last traded price. What shareholders finally recovered is unknown.
  `research_labels_daily` flags every label that runs into a delisting
  (`fwd_ret_21d_hits_delisting`), and backtests use the last price, which
  understates losses on bankruptcies.
- **XBRL starts in 2009 to 2011.** Before that, there are no machine-readable
  fundamentals. Features start in 2012.
- **Point-in-time is to the day, not the minute.** A filing accepted at 10:00
  counts as known at that day's close, which is right for a close-to-close
  backtest and too slow for an intraday one.
- **Microstructure features are synthetic** (ADR 0005) and are not part of
  any finding.
