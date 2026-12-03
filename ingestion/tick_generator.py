"""Synthetic trades and quotes, anchored to real daily bars.

SYNTHETIC DATA. Free tick data does not exist, so this generator makes it.
What is real: each (symbol, day) is built from that day's actual Tiingo bar,
so the first trade prints at the real open, the last at the real close, the
extremes hit the real high and low, and the sizes add up to the real daily
volume. What is made up: everything between those anchors.

How a (symbol, day) is built:
  1. Trade times are drawn from a U-shaped intraday density (busy open and close).
  2. The price path is a piecewise Brownian bridge through open -> low -> high
     -> close (low and high at random times, in either order), clipped to
     [low, high] and rounded to the cent.
  3. Each trade gets a side from a persistent order-flow process. The quote in
     force just before the trade is set so buys print at the ask and sells at
     the bid. That gives the Lee-Ready classifier in ticks_to_bars a known answer.
  4. Sizes are lognormal with round-lot clustering, then scaled to sum exactly
     to the day's volume.

Volume skew: trades are allocated across symbols in proportion to
volume ** skew_exponent, so a handful of names produce most of the rows. That is
what makes the Spark jobs deal with skewed partitions.

Bad ticks are injected for ticks_clean to remove: zero/negative prices,
zero sizes, fat-finger prints, exact duplicate messages, prints outside
regular hours, crossed quotes, and late reports (a real timestamp that arrives
out of sequence). Except for late reports, every bad tick is an extra row, so
the clean trades still reconcile exactly to the real daily volume.

Output (raw zone, one file per day and stream):
  synthetic/trades/ingested_at=.../trades_YYYY-MM-DD.parquet
  synthetic/quotes/ingested_at=.../quotes_YYYY-MM-DD.parquet
  synthetic/manifest/ingested_at=.../manifest.json

Usage:
  python -m ingestion.tick_generator --scale small
  python -m ingestion.tick_generator --scale tiny --dates 2024-06-03,2024-06-04
"""

import argparse
import itertools
import json
import logging
import time
import zlib
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from common.lake import Lake
from common.raw_zone import batch_name, list_raw
from common.universe import load_universe

log = logging.getLogger(__name__)

NEW_YORK = ZoneInfo("America/New_York")
SESSION_SECONDS = 6.5 * 3600  # 09:30 to 16:00

# Total trades per run and the number of trading days they are spread over.
# The trades-per-day rate stays the same when --dates picks the days instead.
SCALES = {
    "tiny": (200_000, 3),
    "small": (10_000_000, 10),
    "medium": (100_000_000, 20),
    "large": (500_000_000, 40),
}

# Injection rates, per clean trade (or per clean quote for crossed quotes).
BAD_TICK_RATES = {
    "zero_price": 2e-5,
    "zero_size": 2e-5,
    "fat_finger": 2e-5,
    "duplicate": 1e-4,
    "outside_session": 5e-4,
    "late_report": 1e-3,
    "crossed_quote": 1e-4,
}

EXCHANGES = np.array(["Q", "N", "P", "Z", "K", "V", "D"])
EXCHANGE_WEIGHTS = np.array([0.18, 0.12, 0.14, 0.10, 0.08, 0.05, 0.33])

TRADE_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("ts", pa.timestamp("us", tz="UTC")),
        ("seq", pa.int64()),
        ("price", pa.float64()),
        ("size", pa.int64()),
        ("exchange", pa.string()),
    ]
)
QUOTE_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("ts", pa.timestamp("us", tz="UTC")),
        ("seq", pa.int64()),
        ("bid", pa.float64()),
        ("bid_size", pa.int64()),
        ("ask", pa.float64()),
        ("ask_size", pa.int64()),
        ("exchange", pa.string()),
    ]
)


@dataclass(frozen=True)
class DailyBar:
    symbol: str
    day: date
    open: float
    high: float
    low: float
    close: float
    volume: int


def load_daily_bars(lake: Lake, symbols: list[str]) -> dict[str, dict[date, DailyBar]]:
    """Raw (unadjusted) daily bars from the newest Tiingo download of each symbol."""
    bars: dict[str, dict[date, DailyBar]] = {}
    for symbol in symbols:
        copies = list_raw(lake, "tiingo", "prices", f"{symbol}.json")
        if not copies:
            raise FileNotFoundError(f"no Tiingo prices for {symbol}; run ingestion.tiingo first")
        newest = max(copies, key=lambda f: f.ingested_at)
        rows = json.loads(newest.path.read_bytes())
        bars[symbol] = {
            (d := date.fromisoformat(r["date"][:10])): DailyBar(
                symbol, d, r["open"], r["high"], r["low"], r["close"], int(r["volume"])
            )
            for r in rows
            if r["volume"] and r["volume"] > 0
        }
    return bars


def choose_days(bars: dict[str, dict[date, DailyBar]], n_days: int, end: date | None) -> list[date]:
    """Most recent n_days on which every tick symbol has a bar."""
    common = set.intersection(*(set(b) for b in bars.values()))
    if end:
        common = {d for d in common if d <= end}
    days = sorted(common)[-n_days:]
    if len(days) < n_days:
        raise ValueError(f"only {len(days)} common trading days available, need {n_days}")
    return days


def allocate_trades(volumes: dict[str, int], total: int, skew_exponent: float) -> dict[str, int]:
    weights = {s: v**skew_exponent for s, v in volumes.items()}
    scale = total / sum(weights.values())
    # Never more trades than shares traded: every trade is at least one share.
    return {s: max(2, min(volumes[s], round(w * scale))) for s, w in weights.items()}


def intraday_offsets_us(rng: np.random.Generator, n: int) -> np.ndarray:
    """Microseconds after 09:30, U-shaped and strictly increasing.

    Trades are at least 2 microseconds apart so each trade's quote can sit
    strictly between it and the previous trade. The first trade is 1 ms after
    the open so its quote is inside the session too.
    """
    u = np.sort(rng.beta(0.6, 0.6, size=n))
    span = int(SESSION_SECONDS * 1e6) - 1_000 - 2 * n - 1
    return 1_000 + (u * span).astype(np.int64) + 2 * np.arange(n, dtype=np.int64)


def bridge(
    rng: np.random.Generator, start: float, end: float, steps: int, sigma: float
) -> np.ndarray:
    """Brownian bridge with `steps` increments from start to end (inclusive of both)."""
    walk = np.concatenate([[0.0], np.cumsum(rng.normal(0.0, sigma, size=steps))])
    k = np.arange(steps + 1) / steps
    return start + walk - k * walk[-1] + k * (end - start)


def price_path(rng: np.random.Generator, bar: DailyBar, n: int) -> np.ndarray:
    if n < 4 or bar.high <= bar.low:
        path = np.full(n, bar.close)
        path[0] = bar.open
        return path
    i_low, i_high = rng.choice(np.arange(1, n - 1), size=2, replace=False)
    anchors = sorted([(0, bar.open), (i_low, bar.low), (i_high, bar.high), (n - 1, bar.close)])
    sigma = (bar.high - bar.low) / np.sqrt(n) * 0.5
    path = np.empty(n)
    for (i0, p0), (i1, p1) in itertools.pairwise(anchors):
        path[i0 : i1 + 1] = bridge(rng, p0, p1, i1 - i0, sigma)
    path = np.clip(np.round(path, 2), bar.low, bar.high)
    # Rounding can move an anchor by a fraction of a cent; put the real values back.
    path[0], path[i_low], path[i_high], path[-1] = bar.open, bar.low, bar.high, bar.close
    return path


def trade_sizes(rng: np.random.Generator, n: int, volume: int) -> np.ndarray:
    raw = rng.lognormal(mean=4.5, sigma=1.1, size=n)
    round_lot = rng.random(n) < 0.45
    raw[round_lot] = np.maximum(100, np.round(raw[round_lot] / 100) * 100)
    exact = raw / raw.sum() * volume
    sizes = np.maximum(1, np.floor(exact)).astype(np.int64)
    # Make the total exact. Flooring loses less than one share per trade, so the
    # shortfall goes to the trades that lost the most. The max(1, ...) floor can
    # overshoot instead; then shares come off the largest prints.
    diff = volume - int(sizes.sum())
    if diff > 0:
        sizes[np.argsort(sizes - exact)[:diff]] += 1
    while diff < 0:
        take = np.argsort(-sizes)[: min(-diff, int((sizes > 1).sum()))]
        sizes[take] -= 1
        diff += len(take)
    return sizes


def order_flow(rng: np.random.Generator, n: int) -> np.ndarray:
    """+1 buy / -1 sell with persistence, like real order flow."""
    # A new side is drawn at ~30% of trades and persists until the next draw.
    draws = rng.random(n) < 0.3
    draws[0] = True
    signs = np.where(rng.random(n) < 0.5, 1, -1).astype(np.int8)
    last_draw = np.maximum.accumulate(np.where(draws, np.arange(n), 0))
    return signs[last_draw]


def generate_symbol_day(
    bar: DailyBar, n_trades: int, spread_bps: float, seed: int
) -> tuple[dict[str, np.ndarray], dict[str, np.ndarray], dict[str, int]]:
    """Clean trades and quotes for one symbol-day, plus injected bad ticks."""
    rng = np.random.default_rng([seed, zlib.crc32(bar.symbol.encode()), bar.day.toordinal()])
    session_open = datetime.combine(bar.day, datetime.min.time(), NEW_YORK).replace(
        hour=9, minute=30
    )
    open_us = int(session_open.astimezone(UTC).timestamp() * 1_000_000)

    t_us = open_us + intraday_offsets_us(rng, n_trades)
    price = price_path(rng, bar, n_trades)
    size = trade_sizes(rng, n_trades, bar.volume)
    side = order_flow(rng, n_trades)
    exchange = rng.choice(EXCHANGES, size=n_trades, p=EXCHANGE_WEIGHTS)

    spread = np.maximum(0.01, np.round(price * spread_bps / 1e4, 2))
    bid = np.where(side > 0, price - spread, price)
    ask = np.where(side > 0, price, price + spread)
    # Quote arrives shortly before its trade but after the previous trade.
    gap = np.diff(t_us, prepend=open_us)
    q_us = t_us - np.minimum(gap - 1, rng.integers(1, 50_000, size=n_trades))
    quote_size = rng.integers(1, 30, size=(2, n_trades)) * 100

    trades = {"ts": t_us, "price": price, "size": size, "exchange": exchange}
    quotes = {
        "ts": q_us,
        "bid": np.round(bid, 2),
        "bid_size": quote_size[0],
        "ask": np.round(ask, 2),
        "ask_size": quote_size[1],
        "exchange": rng.choice(EXCHANGES[:-1], size=n_trades),
    }
    injected = inject_bad_ticks(rng, trades, quotes, bar, open_us)
    return trades, quotes, injected


def inject_bad_ticks(
    rng: np.random.Generator,
    trades: dict[str, np.ndarray],
    quotes: dict[str, np.ndarray],
    bar: DailyBar,
    open_us: int,
) -> dict[str, int]:
    n = len(trades["ts"])
    counts = {k: int(rng.binomial(n, r)) for k, r in BAD_TICK_RATES.items()}

    def extra_trades(k: int, price: np.ndarray, size: np.ndarray, ts: np.ndarray) -> None:
        trades["ts"] = np.concatenate([trades["ts"], ts])
        trades["price"] = np.concatenate([trades["price"], price])
        trades["size"] = np.concatenate([trades["size"], size])
        trades["exchange"] = np.concatenate([trades["exchange"], rng.choice(EXCHANGES, size=k)])

    def random_session_ts(k: int) -> np.ndarray:
        return open_us + rng.integers(0, int(SESSION_SECONDS * 1e6), size=k)

    k = counts["zero_price"]
    extra_trades(
        k, rng.choice([0.0, -0.01], size=k), rng.integers(1, 500, size=k), random_session_ts(k)
    )
    k = counts["zero_size"]
    extra_trades(k, np.full(k, bar.close), np.zeros(k, dtype=np.int64), random_session_ts(k))
    k = counts["fat_finger"]
    # 10-50% away from the price trading at that moment.
    near = rng.integers(0, n, size=k)
    off = rng.choice([-1, 1], size=k) * rng.uniform(0.1, 0.5, size=k)
    extra_trades(
        k,
        np.round(trades["price"][near] * (1 + off), 2),
        rng.integers(1, 500, size=k),
        trades["ts"][near] + rng.integers(1, 1000, size=k),
    )
    k = counts["outside_session"]
    # Pre-market (04:00-09:30) and after-hours (16:00-20:00) prints.
    pre = open_us - rng.integers(1, int(5.5 * 3600e6), size=k)
    post = open_us + int(SESSION_SECONDS * 1e6) + rng.integers(1, int(4 * 3600e6), size=k)
    extra_trades(
        k,
        np.full(k, bar.close),
        rng.integers(1, 300, size=k),
        np.where(rng.random(k) < 0.5, pre, post),
    )

    # Crossed quotes: bid above ask.
    k = counts["crossed_quote"]
    mid = rng.uniform(bar.low, bar.high, size=k)
    quotes["ts"] = np.concatenate([quotes["ts"], random_session_ts(k)])
    quotes["bid"] = np.concatenate([quotes["bid"], np.round(mid + 0.05, 2)])
    quotes["ask"] = np.concatenate([quotes["ask"], np.round(mid - 0.05, 2)])
    quotes["bid_size"] = np.concatenate([quotes["bid_size"], np.full(k, 100)])
    quotes["ask_size"] = np.concatenate([quotes["ask_size"], np.full(k, 100)])
    quotes["exchange"] = np.concatenate([quotes["exchange"], rng.choice(EXCHANGES[:-1], size=k)])

    trades["seq"] = arrival_sequence(rng, trades["ts"], counts["late_report"])
    quotes["seq"] = arrival_sequence(rng, quotes["ts"], 0)

    # Duplicates are re-sent messages: identical rows, same sequence number.
    k = counts["duplicate"]
    dup = rng.integers(0, n, size=k)
    for key in trades:
        trades[key] = np.concatenate([trades[key], trades[key][dup]])
    return counts


def arrival_sequence(rng: np.random.Generator, ts: np.ndarray, n_late: int) -> np.ndarray:
    """Sequence numbers in arrival order. Late reports arrive 0.5-5 s after their timestamp."""
    arrival = ts.astype(np.float64)
    if n_late:
        late = rng.choice(len(ts), size=n_late, replace=False)
        arrival[late] += rng.uniform(0.5e6, 5e6, size=n_late)
    seq = np.empty(len(ts), dtype=np.int64)
    seq[np.argsort(arrival, kind="stable")] = np.arange(1, len(ts) + 1)
    return seq


def spread_by_symbol(volumes: dict[str, int]) -> dict[str, float]:
    """Typical spread in bps: 1 bp for the most traded name, up to ~6 bps for the least."""
    ranked = sorted(volumes, key=volumes.get, reverse=True)
    return {s: 1.0 + 5.0 * i / max(1, len(ranked) - 1) for i, s in enumerate(ranked)}


def to_table(symbol: str, columns: dict[str, np.ndarray], schema: pa.Schema) -> pa.Table:
    # Write in arrival (sequence) order, which is what a feed handler would record.
    order = np.argsort(columns["seq"], kind="stable")
    data = {"symbol": pa.array(np.full(len(order), symbol))}
    for field in schema:
        if field.name == "symbol":
            continue
        values = columns[field.name][order]
        data[field.name] = (
            pa.array(values, type=field.type)
            if field.name != "ts"
            else pa.array(values, type=pa.timestamp("us", tz="UTC"))
        )
    return pa.table(data, schema=schema)


def generate(
    lake: Lake,
    scale: str,
    seed: int,
    skew_exponent: float,
    dates: list[date] | None,
    end: date | None,
) -> Path:
    universe = load_universe()
    symbols = universe.tick_symbols
    total_trades, n_days = SCALES[scale]
    bars = load_daily_bars(lake, symbols)
    days = dates or choose_days(bars, n_days, end)
    ingested_at = datetime.now(UTC)
    trades_dir = lake.raw_dataset("synthetic", "trades") / batch_name(ingested_at)
    quotes_dir = lake.raw_dataset("synthetic", "quotes") / batch_name(ingested_at)
    trades_dir.mkdir(parents=True)
    quotes_dir.mkdir(parents=True)

    per_day = total_trades // n_days
    manifest = {
        "synthetic": True,
        "generator": "ingestion.tick_generator",
        "scale": scale,
        "seed": seed,
        "skew_exponent": skew_exponent,
        "symbols": symbols,
        "days": [d.isoformat() for d in days],
        "rows": {"trades": 0, "quotes": 0},
        "injected_bad_ticks": dict.fromkeys(BAD_TICK_RATES, 0),
    }
    started = time.perf_counter()
    for day in days:
        missing = [s for s in symbols if day not in bars[s]]
        if missing:
            raise ValueError(f"{day}: no daily bar for {missing}")
        volumes = {s: bars[s][day].volume for s in symbols}
        allocation = allocate_trades(volumes, per_day, skew_exponent)
        spreads = spread_by_symbol(volumes)
        with (
            pq.ParquetWriter(
                trades_dir / f"trades_{day}.parquet", TRADE_SCHEMA, compression="zstd"
            ) as tw,
            pq.ParquetWriter(
                quotes_dir / f"quotes_{day}.parquet", QUOTE_SCHEMA, compression="zstd"
            ) as qw,
        ):
            for symbol in symbols:
                trades, quotes, injected = generate_symbol_day(
                    bars[symbol][day], allocation[symbol], spreads[symbol], seed
                )
                tw.write_table(to_table(symbol, trades, TRADE_SCHEMA))
                qw.write_table(to_table(symbol, quotes, QUOTE_SCHEMA))
                manifest["rows"]["trades"] += len(trades["ts"])
                manifest["rows"]["quotes"] += len(quotes["ts"])
                for key, value in injected.items():
                    manifest["injected_bad_ticks"][key] += value
        log.info("%s: %s trades so far", day, f"{manifest['rows']['trades']:,}")

    manifest["generation_seconds"] = round(time.perf_counter() - started, 1)
    manifest_dir = lake.raw_dataset("synthetic", "manifest") / batch_name(ingested_at)
    manifest_dir.mkdir(parents=True)
    (manifest_dir / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest_dir / "manifest.json"


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--scale", choices=list(SCALES), default="small")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--skew-exponent", type=float, default=1.2)
    parser.add_argument(
        "--dates", help="comma-separated trading days, overrides --scale's day count"
    )
    parser.add_argument("--end-date", help="last day to generate (default: latest common day)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    dates = [date.fromisoformat(d) for d in args.dates.split(",")] if args.dates else None
    end = date.fromisoformat(args.end_date) if args.end_date else None
    path = generate(Lake.from_env(), args.scale, args.seed, args.skew_exponent, dates, end)
    print(json.dumps(json.loads(path.read_text()), indent=2))


if __name__ == "__main__":
    main()
