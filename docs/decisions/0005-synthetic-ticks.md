# 0005: Synthetic ticks, anchored to real daily bars

Status: accepted

## Context

I wanted a high-volume, skewed dataset to show Spark work on: deduplication,
outlier filtering, an as-of join between trades and quotes, and aggregation to
bars. Real tick data is not free. TAQ and similar feeds cost thousands of
dollars a year and their licenses do not allow publishing derived datasets in
a public repo.

## Decision

`ingestion/tick_generator.py` generates trades and quotes for 50 symbols,
built so that each (symbol, day) reproduces that day's real Tiingo bar:

- the first trade is at the real open, the last at the real close, and the
  extremes hit the real high and low;
- trade sizes add up exactly to the real daily volume;
- trades are spread across symbols in proportion to volume^1.2, so a few names
  produce most of the rows (the skew the Spark job has to handle);
- each trade's quote is set so buys print at the ask and sells at the bid,
  which gives the Lee-Ready classifier a known right answer;
- bad ticks are injected at known rates: zero prices, zero sizes, fat-finger
  prints, duplicate messages, prints outside regular hours, crossed quotes,
  and late reports.

Scales: `tiny` (200k trades, CI), `small` (10M), `medium` (100M), `large`
(500M+). `small` generates in about 7 seconds with a peak of about 460 MB of
memory, because the generator is vectorized numpy and writes one day at a time.

## Why this is useful even though it is fake

Because the right answers are known, the tick pipeline can be tested exactly:

- every injected bad tick must land in the quarantine table with the right
  reason code (on the fixture the counts match the injection counts exactly);
- clean ticks must rebuild the real bar: dbt tests
  `tick_volume_reconciles_to_daily_bar` and `tick_ohlc_reconciles_to_daily_bar`
  check all 500 symbol-days at `small` scale;
- every clean trade prints at the bid or the ask, so Lee-Ready must classify
  all of them by the quote rule and leave none unclassified (it does: 100% of
  volume gets a side).

A real feed would have none of these answers.

## Limits, stated plainly

The microstructure features (spread, order imbalance, intraday realized
volatility) are synthetic. They carry `is_synthetic = true` in silver and are
labeled synthetic in every doc. They cover only the generated days, so the
research layer leaves them out of the factor tests. Nothing in `findings.md`
uses them.

The price path between the anchors is a Brownian bridge. It has no
microstructure noise model, no queue dynamics and no information content.
The data is good for testing a pipeline and useless for testing a trading idea.

## What I chose not to do

- Crypto tick data. It is free, but it is a different market structure
  (24/7, no official close, no Lee-Ready convention) and would not connect to
  the equity universe.
- Simulating the full order book. That would be far more code, and nothing
  downstream would use it.
