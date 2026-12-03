# Point in time

Every number in this platform is stored with when it was true and when it was
known. This page explains the rules, walks through one restatement end to end,
and describes how the tests prove that the research feature table never uses
the future.

## When is a number known?

For a fundamental number, `known_date` is the first trading day a close-of-day
backtest could have used it:

1. Take the filing's acceptance time from EDGAR's submissions file. It is
   Eastern time, even though the field ends in `Z`. (EDGAR assigns filings
   accepted after 17:30 ET to the next business day, which only works if the
   timestamp is Eastern.)
2. Accepted before 16:00 ET: known that day. Otherwise: known the next
   calendar day.
3. No acceptance time: filing date plus one day, which is never early.
4. `known_date` is never before the filing date (a dbt test checks).

In gold, the feature table attaches values with `ASOF JOIN ... on trade_date >=
as_of`. A `known_date` on a weekend or holiday is therefore used from the next
trading day.

For macro data, a value is known from its ALFRED `realtime_start`, the day that
vintage was published. Each vintage is stored as a half-open window
`[valid_from, valid_to)`.

## A restatement, end to end

The fixture company RSTA (fictional) reports FY2019 in a 10-K, then restates it
in a 10-K/A four months later. These are the rows in `fct_fundamentals_pit` for
annual net income:

| period_end | version | value | form | accepted (ET) | known_date | restatement |
|---|---|---|---|---|---|---|
| 2018-12-31 | 1 | 4,007.3M | 10-K | 2019-02-27 17:45 | 2019-02-28 | |
| 2019-12-31 | 1 | 5,316.7M | 10-K | 2020-02-26 20:46 | 2020-02-27 | |
| 2019-12-31 | 2 | 4,253.3M | 10-K/A | 2020-06-15 17:59 | 2020-06-16 | -20% |
| 2019-12-31 | 3 | 4,253.3M | 10-K | 2021-02-26 06:05 | 2021-02-26 | no (same value) |

Both FY2019 filings were accepted after the close, so each is known the next
day. Later 10-Ks repeat FY2019 as a comparative; those are new versions but not
restatements, because the value did not change.

Here is earnings yield (annual net income / market cap) for RSTA in the two
feature tables:

| trade_date | point-in-time | uses | naive | uses |
|---|---|---|---|---|
| 2019-12-31 | 0.0782 | FY2018, public 2019-02-28 | 0.0830 | restated FY2019, public 2020-06-16 |
| 2020-02-26 | 0.1016 | FY2018 | 0.1081 | restated FY2019 |
| 2020-02-27 | 0.1393 | FY2019 as first filed | 0.1114 | restated FY2019 |
| 2020-06-15 | 0.1304 | FY2019 as first filed | 0.1043 | restated FY2019 |
| 2020-06-16 | 0.1043 | FY2019 restated | 0.1043 | restated FY2019 |

The naive table uses a number on 2019-12-31 that nobody outside the company had
until 2020-06-16, five and a half months later. Between 2020-02-27 and
2020-06-15 it also uses the wrong number: the market was trading on 5,316.7M
and the naive table says 4,253.3M. From 2020-06-16 the two tables agree.

## How "latest" is defined

`int_fundamentals_timeline` answers "what would a researcher have called the
latest net income on date d?" with two rules:

1. The latest period is the newest `period_end` among versions known by d.
2. Its value is the newest version of that period known by d.

Rule 1 matters because one filing reports several periods. On 2020-06-16 the
newest filing is the 10-K/A, but it is about FY2019. If FY2020 had already been
reported, FY2020 would still be the latest period. A running maximum of
`period_end` over `known_date` gives the latest period. An ASOF join on
`(security, metric, period_end)` then gives its value as of each date.

## Proving there is no look-ahead

Every value in `research_features_daily` carries a lineage column: the day the
source value behind it became public (`net_income_known_date`,
`cpi_known_date`, and so on, 12 in all). Four layers of tests use them.

1. `no_look_ahead` (a custom generic dbt test) runs on every lineage column
   and fails the build if any `*_known_date > trade_date`. Severity is error.
2. `assert_feature_sources_were_public` checks the same thing independently.
   It joins each accession used by a feature back to `fct_fundamentals_pit` and
   checks that the accession's first `known_date` is on or before the row's
   date. A bug that produced a wrong lineage date would pass test 1 and fail
   this one.
3. The test of the test. The naive table is built by the same macro, so its
   lineage columns are honest about the future. `assert_naive_features_fail_lookahead_check`
   requires that the look-ahead condition does find rows there. If the check
   were ever weakened to a no-op, this test would fail.
4. `tests/test_dbt_lookahead.py` copies the warehouse, moves one
   `net_income_known_date` in one row one day past its `trade_date`, runs the
   dbt test, and asserts that exactly `no_look_ahead__net_income` fails. On
   the clean copy every check passes.

Labels (`fwd_ret_21d`) are in their own table, `research_labels_daily`, and
`assert_labels_not_in_feature_table` fails if a forward-looking column ever
appears in the feature table.

## How much look-ahead the naive table has

`dq_lookahead_exposure` measures it. On the fixture, 49% of naive rows use a
balance sheet value before it was public (median 23 to 24 days early), and 18%
use a net income figure early (median 34 days). Real-data numbers go in
[findings.md](findings.md).
