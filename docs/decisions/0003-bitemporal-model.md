# 0003: Store every number with when it was true and when it was known

Status: accepted

## Context

A fundamental number has two dates. Apple's FY2019 net income describes the
period ending 2019-09-28 (business time). It became public when the 10-K was
accepted by EDGAR on 2019-10-31 (knowledge time). If that number is later
restated, there are two versions of the same business fact, each with its own
knowledge time.

Most fundamentals datasets keep one value per period, keyed by period end.
A backtest built on that table uses numbers weeks before they were public, and
uses restated values that nobody had at the time. Macro data has the same
problem: today's CPI history includes revisions that were not known when each
month was first released.

## Decision

Every fact table in silver and gold stores both time axes, and keeps every
version instead of overwriting:

- Business time: `period_start`, `period_end` (fundamentals) or
  `observation_date` (macro).
- Knowledge time: `known_date`, plus half-open `valid_from` and `valid_to`
  (the version is current for `valid_from <= d < valid_to`). The newest
  version has `valid_to = 9999-12-31`.

A third timestamp, `first_seen_at`, records when this platform first saw a fact
(which companyfacts snapshot). It is for auditing the pipeline, not for
research.

## Rules

`known_date` for a filing: EDGAR's acceptance time is in Eastern time, even
though the field ends in `Z`. If the filing was accepted before the 16:00
close, the number is usable at that day's close. If it was accepted after,
it is usable from the next day. I add one calendar day, and the ASOF join in
dbt moves it to the next trading day. With no acceptance time, I use the filing
date plus one, which is never early. `known_date` is never before the filing
date; a dbt test checks that.

For ALFRED, `realtime_start` is the knowledge time. ALFRED's `realtime_end` is
inclusive, so `valid_to = realtime_end + 1 day` to keep every window half-open.

Versions of one period are numbered by knowledge time. A version counts as a
restatement only if its value differs from the previous version by more than
1e-4 relative, because some filers re-report a rounded copy of the same number.

## Why half-open windows

Half-open windows tile without overlaps or gaps. `valid_to` of one version
equals `valid_from` of the next, and "the version current on d" is one
comparison on each side. A dbt test
(`no_overlapping_windows`) checks that no two versions of the same key overlap.

## Trade-offs

Every lookup is now an as-of query rather than a plain join. In dbt that is
DuckDB's `ASOF JOIN`; on engines without it, it is more verbose (ADR 0001).

The fundamentals table is larger than a latest-only table. On the fixture
there are 21,615 versions for about 1,800 company-periods per metric. That is
still small next to prices.

## What I chose not to do

- Daily snapshots of "everything known today". Simple to query, but it
  multiplies storage by the number of days and still loses intraday order.
- SCD type 2 on a latest-value table. That gives validity windows but
  derives them from when my pipeline ran, not from when the SEC published.
  On a backfill every window would start on the backfill date.
