"""Tests for the Polars SILVER/GOLD batch transforms.

Uses a synthetic, network-free candle frame so it runs in CI. Confirms the
Polars wiring around the kernel: null warm-up, per-series independence, and that
GOLD signal detection agrees with the pure-Python reference.
"""

from __future__ import annotations

import polars as pl
from batch.eod_polars import signals_from_silver

from macd_screener.core import detect_signals, macd
from macd_screener.indicators import CANDLE_SCHEMA, add_macd


def _make_frame(symbol: str, closes: list[float], interval: int = 1440) -> pl.DataFrame:
    n = len(closes)
    return pl.DataFrame(
        {
            "symbol": [symbol] * n,
            "interval": [interval] * n,
            "open_time": [1_700_000_000 + i * interval * 60 for i in range(n)],
            "open": closes,
            "high": [c * 1.01 for c in closes],
            "low": [c * 0.99 for c in closes],
            "close": closes,
            "vwap": closes,
            "volume": [1.0] * n,
            "count": [1] * n,
            "source": ["test"] * n,
        },
        schema_overrides=CANDLE_SCHEMA,
    )


def test_add_macd_matches_kernel_and_warmup_is_null():
    closes = [100 + i * 0.5 for i in range(60)]
    df = _make_frame("BTC/USD", closes)
    out = add_macd(df).sort("open_time")

    macd_line, signal_line, hist = macd(closes)
    assert out["macd"].to_list()[:25] == [None] * 25  # warm-up null, not zero
    # spot-check a defined value
    assert abs(out["macd"].to_list()[40] - macd_line[40]) < 1e-9
    assert abs(out["signal"].to_list()[40] - signal_line[40]) < 1e-9


def test_add_macd_is_per_series_independent():
    a = _make_frame("BTC/USD", [100 + i for i in range(50)])
    b = _make_frame("ETH/USD", [10 + i * 0.1 for i in range(50)])
    out = add_macd(pl.concat([a, b]))
    # Each symbol computed on its own closes -> compare to isolated computation.
    only_a = add_macd(a).sort("open_time")["macd"].to_list()
    got_a = out.filter(pl.col("symbol") == "BTC/USD").sort("open_time")["macd"].to_list()
    assert got_a == only_a


def test_signals_from_silver_matches_reference():
    closes = (
        [100 - i for i in range(40)]
        + [60 + i * 2 for i in range(40)]
        + [140 - i * 2 for i in range(40)]
    )
    silver = add_macd(_make_frame("BTC/USD", closes)).sort("open_time")
    gold = signals_from_silver(silver)

    ref = detect_signals(silver["macd"].to_list(), silver["signal"].to_list())
    assert gold.height == len(ref)
    assert set(gold["signal_type"].to_list()) == {k for _, k in ref}
