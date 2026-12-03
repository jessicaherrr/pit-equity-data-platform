-- DELIBERATELY WRONG. Do not use for research.
--
-- Same feature code as research_features_daily, fed with naive timelines:
-- fundamentals keyed by period end using the latest restated value, and macro
-- series keyed by observation date using today's revised values. This is how a
-- quick backtest is often built. It exists for the leakage demo only.
--
-- The *_known_date columns still hold the true publication dates, so the
-- look-ahead check can measure how often this table uses numbers that were
-- not public yet (tests/assert_naive_features_fail_lookahead_check.sql).

{{ feature_table(ref('int_fundamentals_timeline_naive'), ref('int_macro_timeline_naive')) }}
