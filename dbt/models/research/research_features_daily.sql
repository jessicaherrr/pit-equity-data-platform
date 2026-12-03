-- The research feature table: one row per security per trading day, where every
-- feature uses only data that was public at that day's close.
--
-- Fundamentals and macro values come from timelines keyed by the day the
-- knowledge changed, attached with ASOF joins (see macros/feature_table.sql).
-- Each source's *_known_date is on the row, and the no_look_ahead tests check
-- every one of them against trade_date.
--
-- Labels (forward returns) are deliberately not here. They live in
-- research_labels_daily and are joined only at training time.

{{ feature_table(ref('int_fundamentals_timeline'), ref('int_macro_timeline')) }}
