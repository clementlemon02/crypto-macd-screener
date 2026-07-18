"""EOD batch: compute daily MACD with Polars and emit SILVER + GOLD locally.

Fast single-node path for the daily cadence. Reads BRONZE Parquet (or fetches
fresh daily candles), attaches MACD (SILVER), detects crossover signals (GOLD),
and writes both as Parquet. In the full stack Spark/dbt own these tables on
Iceberg; this Polars job is the lightweight nightly equivalent and the reference
the dbt SQL is checked against.

Usage:
    python -m batch.eod_polars --bronze data/bronze --out data
    python -m batch.eod_polars --fetch          # pull fresh daily candles first
"""

from __future__ import annotations

import argparse
from pathlib import Path

import httpx
import polars as pl

from macd_screener.config import load_universe
from macd_screener.core import detect_signals
from macd_screener.indicators import add_macd, candles_to_frame
from macd_screener.kraken import fetch_ohlc


def load_bronze(bronze_dir: Path) -> pl.DataFrame:
    files = list(bronze_dir.glob("symbol=*/interval=*/candles.parquet"))
    if not files:
        raise SystemExit(f"no BRONZE parquet under {bronze_dir} — run the backfill first")
    return pl.concat([pl.read_parquet(f) for f in files])


def fetch_daily() -> pl.DataFrame:
    universe = load_universe()
    interval = universe.timeframe("1d").minutes
    all_candles = []
    with httpx.Client(timeout=30.0) as client:
        for pair in universe.pairs:
            all_candles.extend(
                fetch_ohlc(pair.rest_pair, interval, symbol=pair.symbol, client=client)
            )
    return candles_to_frame(all_candles)


def signals_from_silver(silver: pl.DataFrame) -> pl.DataFrame:
    """GOLD: one row per detected signal event, per (symbol, interval)."""
    rows = []
    for (symbol, interval), group in silver.sort("open_time").group_by(
        ["symbol", "interval"], maintain_order=True
    ):
        g = group.sort("open_time")
        macd_line = g["macd"].to_list()
        signal_line = g["signal"].to_list()
        open_times = g["open_time"].to_list()
        closes = g["close"].to_list()
        for idx, kind in detect_signals(macd_line, signal_line):
            rows.append(
                {
                    "symbol": symbol,
                    "interval": interval,
                    "open_time": open_times[idx],
                    "signal_type": kind,
                    "close": closes[idx],
                    "macd": macd_line[idx],
                    "signal": signal_line[idx],
                }
            )
    schema = {
        "symbol": pl.Utf8,
        "interval": pl.Int32,
        "open_time": pl.Int64,
        "signal_type": pl.Utf8,
        "close": pl.Float64,
        "macd": pl.Float64,
        "signal": pl.Float64,
    }
    return pl.DataFrame(rows, schema=schema) if rows else pl.DataFrame(schema=schema)


def main() -> None:
    ap = argparse.ArgumentParser(description="EOD MACD batch (Polars)")
    ap.add_argument("--bronze", default="data/bronze")
    ap.add_argument("--out", default="data")
    ap.add_argument(
        "--fetch", action="store_true", help="fetch fresh daily candles instead of reading BRONZE"
    )
    args = ap.parse_args()

    universe = load_universe()
    bronze = fetch_daily() if args.fetch else load_bronze(Path(args.bronze))

    silver = add_macd(bronze, params=universe.macd)
    gold = signals_from_silver(silver)

    out = Path(args.out)
    (out / "silver").mkdir(parents=True, exist_ok=True)
    (out / "gold").mkdir(parents=True, exist_ok=True)
    silver.write_parquet(out / "silver" / "candles_macd.parquet")
    gold.write_parquet(out / "gold" / "signals.parquet")

    latest = (
        gold.sort("open_time")
        .group_by("symbol", maintain_order=True)
        .tail(1)
        .select("symbol", "interval", "open_time", "signal_type", "close")
    )
    print(f"SILVER rows: {silver.height} | GOLD signal events: {gold.height}")
    print("Latest signal per symbol:")
    print(latest)


if __name__ == "__main__":
    main()
