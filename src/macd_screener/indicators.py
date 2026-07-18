"""Apply the MACD kernel across a Polars frame of candles.

This is the SILVER-layer transform for the batch path: given raw candles for one
or many ``(symbol, interval)`` series, attach ``macd`` / ``signal`` / ``hist``
columns computed in strict chronological order per series. The recursive math
comes from :mod:`macd_screener.core` (the same code the stream uses), so Polars
here only does the wrangling — grouping, ordering, joining — not the maths.
"""

from __future__ import annotations

import polars as pl

from .config import MacdParams
from .core import macd

CANDLE_SCHEMA = {
    "symbol": pl.Utf8,
    "interval": pl.Int32,
    "open_time": pl.Int64,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "vwap": pl.Float64,
    "volume": pl.Float64,
    "count": pl.Int64,
    "source": pl.Utf8,
}


def candles_to_frame(candles) -> pl.DataFrame:
    """Build a well-typed frame from an iterable of :class:`~kraken.Candle`."""
    rows = [c.as_dict() for c in candles]
    return pl.DataFrame(rows, schema_overrides=CANDLE_SCHEMA)


def add_macd(df: pl.DataFrame, params: MacdParams | None = None) -> pl.DataFrame:
    """Return ``df`` with ``macd``/``signal``/``hist`` columns.

    Computed independently per ``(symbol, interval)`` group, each sorted by
    ``open_time`` ascending. Warm-up rows carry nulls (never zero) so downstream
    signal detection cannot fire on an undefined indicator.
    """
    params = params or MacdParams()
    if df.is_empty():
        return df.with_columns(
            macd=pl.lit(None, dtype=pl.Float64),
            signal=pl.lit(None, dtype=pl.Float64),
            hist=pl.lit(None, dtype=pl.Float64),
        )

    out_frames: list[pl.DataFrame] = []
    for (_, _), group in df.sort("open_time").group_by(["symbol", "interval"], maintain_order=True):
        closes = group["close"].to_list()
        macd_line, signal_line, hist = macd(
            closes, fast=params.fast, slow=params.slow, signal=params.signal
        )
        out_frames.append(
            group.with_columns(
                macd=pl.Series(macd_line, dtype=pl.Float64),
                signal=pl.Series(signal_line, dtype=pl.Float64),
                hist=pl.Series(hist, dtype=pl.Float64),
            )
        )
    return pl.concat(out_frames)
