"""The synthetic ticks reconcile to the real bar they are built from."""

from datetime import date

import numpy as np

from ingestion.tick_generator import (
    DailyBar,
    allocate_trades,
    generate_symbol_day,
    intraday_offsets_us,
    trade_sizes,
)

BAR = DailyBar(
    "AAA", date(2024, 6, 3), open=100.0, high=103.5, low=98.25, close=101.1, volume=1_234_567
)


def clean_trades(trades: dict[str, np.ndarray], n_clean: int) -> dict[str, np.ndarray]:
    # Injected bad ticks are appended after the clean ones.
    return {k: v[:n_clean] for k, v in trades.items()}


def test_clean_trades_reconcile_to_the_daily_bar() -> None:
    n = 5_000
    trades, _, _ = generate_symbol_day(BAR, n, spread_bps=2.0, seed=7)
    clean = clean_trades(trades, n)
    order = np.argsort(clean["ts"], kind="stable")
    price = clean["price"][order]
    assert price[0] == BAR.open
    assert price[-1] == BAR.close
    assert price.max() == BAR.high
    assert price.min() == BAR.low
    assert clean["size"].sum() == BAR.volume


def test_buys_print_at_the_ask_and_sells_at_the_bid() -> None:
    n = 2_000
    trades, quotes, _ = generate_symbol_day(BAR, n, spread_bps=2.0, seed=7)
    price = np.round(trades["price"][:n], 2)
    at_bid_or_ask = (price == quotes["bid"][:n]) | (price == quotes["ask"][:n])
    assert at_bid_or_ask.all()
    assert (quotes["ts"][:n] < trades["ts"][:n]).all()


def test_generation_is_deterministic() -> None:
    a, _, _ = generate_symbol_day(BAR, 1_000, 2.0, seed=7)
    b, _, _ = generate_symbol_day(BAR, 1_000, 2.0, seed=7)
    assert np.array_equal(a["price"], b["price"]) and np.array_equal(a["ts"], b["ts"])


def test_intraday_offsets_are_strictly_increasing() -> None:
    offsets = intraday_offsets_us(np.random.default_rng(1), 100_000)
    assert (np.diff(offsets) > 0).all()
    assert offsets[-1] < 6.5 * 3600 * 1e6


def test_trade_sizes_sum_exactly_to_volume() -> None:
    sizes = trade_sizes(np.random.default_rng(1), 777, 1_000_003)
    assert sizes.sum() == 1_000_003 and (sizes > 0).all()


def test_volume_skew_concentrates_trades() -> None:
    volumes = {f"S{i}": int(1e6 / (i + 1)) for i in range(50)}
    allocation = allocate_trades(volumes, 1_000_000, skew_exponent=1.2)
    top5 = sum(sorted(allocation.values(), reverse=True)[:5])
    assert top5 / sum(allocation.values()) > 0.5
