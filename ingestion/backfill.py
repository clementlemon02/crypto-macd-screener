"""Historical backfill entrypoint: Kraken REST -> Parquet (BRONZE landing).

Paginates Kraken's OHLC endpoint (which returns ~720 candles per call) using the
``since`` cursor until it reaches the present, then writes the raw candles as
Parquet partitioned by symbol/interval. In the full stack Spark registers these
files into the Iceberg BRONZE table; locally the Parquet is directly queryable by
Polars/DuckDB.

This backfill also produces the warm-up history the streaming job loads to seed
its EMA state, so live signals are trustworthy from the first candle.

Usage:
    python -m ingestion.backfill --interval 1440 --out data/bronze
    python -m ingestion.backfill --symbol BTC/USD --interval 60
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import httpx
import polars as pl

from macd_screener.config import Pair, load_universe
from macd_screener.indicators import candles_to_frame
from macd_screener.kraken import Candle, fetch_ohlc


def backfill_pair(
    pair: Pair, interval: int, client: httpx.Client, max_pages: int = 20
) -> list[Candle]:
    """Page through history for one pair/interval until exhausted or capped."""
    all_candles: dict[int, Candle] = {}
    since: int | None = None
    for _ in range(max_pages):
        batch = fetch_ohlc(pair.rest_pair, interval, symbol=pair.symbol, since=since, client=client)
        if not batch:
            break
        for c in batch:
            all_candles[c.open_time] = c  # dedupe by open_time
        newest = max(c.open_time for c in batch)
        if since is not None and newest <= since:
            break
        since = newest
        time.sleep(1.0)  # be polite to the public endpoint
    return [all_candles[t] for t in sorted(all_candles)]


def write_parquet(candles: list[Candle], out_dir: Path) -> Path:
    frame = candles_to_frame(candles)
    # Partition dir key is `pair`, NOT `symbol`: a `symbol=` directory would be
    # picked up by Spark's Hive partition discovery and *shadow* the canonical
    # `symbol` column inside the files, silently rewriting "BTC/USD" as "BTC-USD".
    sym = candles[0].symbol.replace("/", "-")
    interval = candles[0].interval
    dest = out_dir / f"pair={sym}" / f"interval={interval}"
    dest.mkdir(parents=True, exist_ok=True)
    path = dest / "candles.parquet"
    frame.write_parquet(path)
    return path


def main() -> None:
    ap = argparse.ArgumentParser(description="Backfill Kraken OHLC history to Parquet")
    ap.add_argument("--symbol", help="canonical symbol, e.g. BTC/USD (default: all)")
    ap.add_argument("--interval", type=int, default=1440, help="OHLC interval minutes")
    ap.add_argument("--out", default="data/bronze", help="output directory")
    ap.add_argument("--max-pages", type=int, default=20)
    args = ap.parse_args()

    universe = load_universe()
    pairs = [p for p in universe.pairs if args.symbol is None or p.symbol == args.symbol]
    if not pairs:
        raise SystemExit(f"symbol {args.symbol!r} not in universe")

    out_dir = Path(args.out)
    with httpx.Client(timeout=30.0) as client:
        for pair in pairs:
            candles = backfill_pair(pair, args.interval, client, max_pages=args.max_pages)
            if not candles:
                print(f"[skip] {pair.symbol} interval={args.interval}: no data")
                continue
            path = write_parquet(candles, out_dir)
            span = pl.from_dict({"t": [candles[0].open_time, candles[-1].open_time]})["t"].to_list()
            print(
                f"[ok] {pair.symbol} interval={args.interval}: {len(candles)} candles "
                f"({span[0]}..{span[1]}) -> {path}"
            )


if __name__ == "__main__":
    main()
