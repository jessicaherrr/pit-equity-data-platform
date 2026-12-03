# Data model

## Gold tables and how they join

```mermaid
flowchart TB
    SEC["dim_security: one row per security"]
    TICK["dim_ticker_history: one row per security and ticker window"]
    CAL["dim_trading_calendar: one row per trading day"]
    PX["fct_prices_daily: one row per security and trading day"]
    FUND["fct_fundamentals_pit: one row per version of a reported number"]
    MACRO["fct_macro_vintages: one row per series, observation and vintage"]
    MICRO["fct_microstructure_daily: one row per security and tick day, SYNTHETIC"]
    FEAT["research_features_daily: one row per security and trading day"]
    NAIVE["research_features_naive_daily: same grain, naive timelines"]
    LABEL["research_labels_daily: one row per security and trading day"]

    SEC --> TICK
    SEC --> PX
    SEC --> FUND
    SEC --> MICRO
    CAL --> PX
    PX --> FEAT
    FUND -->|"ASOF on known_date"| FEAT
    MACRO -->|"ASOF on valid_from"| FEAT
    MICRO --> FEAT
    PX --> LABEL
    FUND -->|"ASOF on period_end, latest version"| NAIVE
    MACRO -->|"ASOF on observation_date, final vintage"| NAIVE
    PX --> NAIVE
```

Every security-level table joins on `security_id`. Every time-series table
joins on `trade_date`, which is always a row of `dim_trading_calendar`.

## Grain of every table

| Table | Grain | Key columns | Notes |
|---|---|---|---|
| `dim_security` | security | `security_id` | `S` + 10-digit CIK. Delisting status, Tiingo coverage, first and last price date. |
| `dim_ticker_history` | security, ticker window | `security_id`, `valid_from` | Half-open. A ticker can map to different securities in different windows. |
| `dim_trading_calendar` | trading day | `trade_date` | A day counts if at least half the listed securities have a price. `is_month_end` drives the monthly research panel. |
| `fct_prices_daily` | security, trading day | `security_id`, `trade_date` | Raw OHLCV, my adjustment factor, adjusted prices, total return `ret_1d`, the vendor's adjusted close and both reconciliation differences. |
| `fct_fundamentals_pit` | version of a number | `security_id`, `metric`, `period_type`, `period_start`, `period_end`, `version_number` | Bitemporal. `known_date`, `valid_from`, `valid_to`, `is_restatement`, `restatement_pct`, the accession that reported it. |
| `fct_macro_vintages` | series, observation, vintage | `series_id`, `observation_date`, `valid_from` | Every ALFRED vintage, `is_first_release`, `is_current_vintage`. |
| `fct_microstructure_daily` | security, tick day | `security_id`, `trade_date` | SYNTHETIC. VWAP, realized volatility, spread, order imbalance, rejected tick counts. |
| `research_features_daily` | security, trading day | `security_id`, `trade_date` | 8 stock features, 3 macro features, 4 microstructure features, and a `*_known_date` lineage column for every source value used. |
| `research_features_naive_daily` | security, trading day | `security_id`, `trade_date` | Built by the same macro from naive timelines. Exists only for the leakage demo and the test-of-the-test. |
| `research_labels_daily` | security, trading day | `security_id`, `trade_date` | `fwd_ret_21d` and `fwd_ret_21d_hits_delisting`. Separate from features so a label can never be selected as a feature by accident. |

## Intermediate models

| Model | Grain | What it is |
|---|---|---|
| `int_fundamentals_timeline` | security, metric, as-of date | For every date knowledge changed: the latest period known, its newest known value, and the year-earlier value as known then. |
| `int_macro_timeline` | series, as-of date | The newest observation and its value as known on each publication date. |
| `int_price_features` | security, trading day | Momentum 12-1, 1-month reversal, 60-day volatility, 20-day dollar volume. |
| `*_naive` versions | same | Keyed by period end or observation date, with final values. |

## Data quality models

| Model | Grain | Question it answers |
|---|---|---|
| `dq_adjustment_reconciliation` | security | Where do my adjusted prices disagree with the vendor's, and on which dates do the returns differ? |
| `dq_restatements` | metric, period type | How often is a number changed after it is first reported, and by how much? |
| `dq_survivorship` | delisting reason | How much of the universe disappeared, and how much of it the price source still serves? |
| `dq_trading_day_gaps` | security | Missing trading days inside each security's price history. |
| `dq_lookahead_exposure` | feature input | Share of naive rows that used a value before it was public, and by how many days. |
| `dq_macro_revisions` | series | How many observations were revised, and the median and maximum revision. |
| `dq_tick_reconciliation` | security, tick day | Do clean ticks rebuild the real daily bar? |
| `dq_tick_rejections` | stream, reason | Rows and volume quarantined per reason. |

## Silver tables

| Table | Grain | Partitioning |
|---|---|---|
| `security_master`, `ticker_history`, `security_cik_history` | security / window | none (hundreds of rows) |
| `prices_daily`, `corporate_actions` | security, day / action | none (about 2M rows at real scale) |
| `edgar_facts` | fact as reported in one filing | `filed_year`, Z-ordered by `(concept, cik)` |
| `fundamentals_pit` | version of a curated number | none |
| `macro_vintages` | series, observation, vintage | none |
| `trades_clean`, `trades_rejected`, `quotes_clean`, `quotes_rejected` | one tick | `trade_date` |
| `bars_1min` | security, minute | `trade_date` |
| `microstructure_daily`, `tick_quality` | security, day | `trade_date` |
