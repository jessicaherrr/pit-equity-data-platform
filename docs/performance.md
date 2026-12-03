# Performance

All numbers on this page were measured on one laptop: Apple M4, 10 cores, 16 GB
of memory, Spark 4 in local mode. They are single runs on a shared machine, so
treat differences under about 10% as noise.

## Pipeline runtimes on the fixture

Fixture dataset with `small` synthetic ticks (10,006,643 trades and 10,000,983
quotes for 50 symbols over 10 days), Spark profile `ci` (2 cores, 2 GB):

| Step | Seconds | Output |
|---|---|---|
| tick generation (`--scale small`) | 6.8 | 20M rows of Parquet, peak memory about 460 MB |
| bronze_sec | 6.0 | 57 submissions files, 2 companyfacts snapshots |
| bronze_fred, bronze_tiingo | 2.2 | |
| bronze_ticks | 36.1 | 20 Parquet files into 2 Delta tables |
| silver_reference | 6.9 | 55 securities |
| prices_adjust | 5.5 | 106,399 price rows |
| edgar_facts_flatten | 8.5 | 28,364 facts, then 1 new fact from the second snapshot |
| edgar_fundamentals_pit | 5.2 | 21,615 versions |
| silver_macro | 4.3 | 7,804 vintages |
| ticks_clean | 90.6 | 10,000,003 clean trades, 6,640 rejected |
| ticks_to_bars (tuned mode) | 49.5 | 500 symbol-days |
| dbt build (105 nodes) | about 3 | |

The ticks dominate, as they should. The rest is small enough that Spark's fixed
overhead (job scheduling, Delta commits) is most of its runtime.

## The skew problem in ticks_to_bars

Classifying a trade as a buy or a sell (Lee-Ready) needs the quote in force
when it printed: an as-of join. Spark has no ASOF join, so I union trades and
quotes, sort by time and carry the last quote forward with
`last(..., ignorenulls)` over a window. The window has to be partitioned so that
each partition contains a symbol's rows in time order.

The obvious partitioning is by symbol. With realistic volume, that is badly
skewed: the generator gives trades to symbols in proportion to volume^1.2, so a
few names hold most of the rows, and the task that gets the busiest symbol sets
the runtime while the other cores sit idle.

**Tuned version: time-bucket salting.** I partition by (symbol, day, 30-minute
bucket) instead. That cuts the busiest symbol into 13 pieces per day. The
catch is the first trades of each bucket: the quote in force may sit in an
earlier bucket. So I compute the last quote and the last trade price of every
bucket (one row per symbol, day and bucket, a few thousand rows), carry them
forward to later buckets, broadcast that small table, and use it as the
fallback. A unit test checks the hard cases: a bucket with trades but no
quotes, and a trade at the mid whose tick test needs a price from an earlier
bucket.

**Baseline**: partition by symbol only, with adaptive query execution and
automatic broadcast joins turned off, so Spark cannot rescue the plan.

`make benchmark-ticks` runs both modes on the same clean ticks, writes to
Spark's `noop` sink (computes everything, stores nothing), and takes the best of
3 runs after a warm-up. It also checks that both modes produce the same daily
features: 0 rows differ.

**`small`: 10M trades and 10M quotes, profile `small` (10 cores, 4 GB)**

| | baseline | tuned |
|---|---|---|
| runtime, best of 3 (s) | **10.2** | 13.0 |
| window partitions | 50 | 6,500 |
| largest partition (rows) | 6,646,408 | 130,617 |
| largest partition, share of all rows | 33% | 0.7% |

The salting does what it is meant to do: the largest partition goes from a
third of all rows to under 1%. **And the tuned version is slower.** At this
size the biggest partition is still only a few seconds of sorting for one
core, while salting adds an aggregation, a second window and a broadcast join.
The fix costs more than the problem.

**`medium`: 100M trades and 100M quotes, profile `medium` (4 tasks, 8 GB)**

| | baseline | tuned |
|---|---|---|
| runtime, best of 3 (s) | **237.4** | 309.8 |
| window partitions | 50 | 13,000 |
| largest partition (rows) | 65,021,650 | 652,828 |
| largest partition, share of all rows | 33% | 0.3% |

Same result at 10 times the data: 0 rows differ, and baseline is about 25%
faster.

**Why, and what I did about it.** A stage cannot finish faster than
max(largest task, total work / cores). With 4 tasks running at once, an even
split gives each task 25% of the work, and the busiest symbol's partition is
33%: skew costs at most about 1.3 times the ideal. Salting removes that, but it
pays for it with an extra aggregation, a second window and a broadcast join,
which cost about as much again. On a cluster the arithmetic flips. With 64
cores an even share is 1.6%, so the same 33% task makes the stage about 20
times slower than it needs to be, and salting is the fix. I have not measured
that, because I do not have a cluster.

So the pipeline runs `baseline` by default, and `tuned` stays in the code,
unit-tested to give identical answers, as the version to use on a cluster
(`ticks_to_bars.run(..., mode="tuned")`). I would rather show a measured
negative result than a tuning I could not justify on the hardware I have.

## Other choices, and why

**Spreading the duplicate check.** `ticks_clean` finds duplicate messages with a
window over (symbol, day, sequence number). The sequence number is nearly
unique, so that shuffle is spread evenly even though the symbols are not.

**Broadcasting small lookup tables.** The per-minute median used by the price
outlier filter is one row per (symbol, minute), about 20,000 rows a day, and is
joined back to every trade with an explicit broadcast. The same goes for ticker
history (hundreds of rows) in the as-of join that maps tickers to
`security_id`, and for the fundamentals concept map (16 rows).

**Partitioning silver by what the next reader filters on.** Tick tables are
partitioned by `trade_date`, which is also the unit of reprocessing:
`replaceWhere` rewrites one day atomically. `edgar_facts` is partitioned by
`filed_year` (about 18 partitions of similar size; concept or CIK would make
tens of thousands of tiny files) and Z-ordered by `(concept, cik)`, because the
next job reads a few concepts for a few hundred CIKs.

**Reading a 1.3 GB zip without unzipping it.** companyfacts.zip holds one JSON
file per company. Spark cannot split a zip, so instead of reading it as one file
I list its member names on the driver, parallelize the names, and let each task
open the zip and read only its members. The zip is read in parallel, and
nothing is extracted to disk.

**Shuffle partitions per profile.** 4 (`ci`), 16 (`small`), 64 (`medium`), 200
(`large`). AQE coalesces small shuffle partitions at runtime, so these are
upper bounds, not targets.

## Spark UI screenshots

To add after a `small`-scale run with the UI on (`SPARK_PROFILE=small make
benchmark-ticks`, then http://localhost:4040 while it runs):

- `docs/img/spark_ui_baseline_tasks.png`: the window stage in baseline mode,
  task duration distribution (expect one long task per busy symbol).
- `docs/img/spark_ui_tuned_tasks.png`: the same stage in tuned mode.
- `docs/img/spark_ui_broadcast.png`: the SQL tab showing `BroadcastHashJoin` for
  the carried-quote table.

## Running bigger scales: what broke at 100M

`medium` (100M trades, 20 days) on the same laptop, `SPARK_PROFILE=medium`:

| Step | Seconds |
|---|---|
| tick generation | 61.7 |
| bronze_ticks (200M rows) | 335 |
| ticks_clean | 731 |
| ticks_to_bars (tuned) | 887 |

The first two attempts at `ticks_clean` failed with `java.lang.OutOfMemoryError:
Java heap space`, first while a window sort was spilling and then while it was
reading its spill files back. Three settings of mine were to blame:

- `ticks_clean` cached its two tagged 100M-row DataFrames in memory, to reuse
  them across six writes. They now persist to disk only (`DISK_ONLY`).
- The `medium` and `large` profiles set `spark.memory.fraction` to 0.7. That
  leaves less heap for everything outside Spark's managed memory, including
  spill buffers. Removed.
- `local[*]` ran 10 tasks at once on 8 GB, about 450 MB of execution memory per
  task. The busiest symbol-day is a single window partition and does not
  split. Every sort spilled hundreds of small files, and each spill reader
  allocates its own buffer. `medium` and `large` now run `local[4]`, which
  gives each sort about 1 GB.

`large` (500M+ trades) uses the same settings with a 10 GB heap and needs about
40 GB of free disk for spill and output. It is configured but I have not run it.

I also tested turning off Delta's `optimizeWrite` for the bronze tick load, on
the theory that its shuffle was the slow part. 335 s without it against 343 s
with it: no difference, so I left it on.
