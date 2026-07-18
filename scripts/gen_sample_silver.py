"""Generate deterministic SILVER + BRONZE parquet with no network — used by CI.

Produces candles + MACD for a couple of synthetic symbols so `dbt build` has an
input in a hermetic pipeline. Reuses the same kernel as production.

BRONZE is emitted too because the ML feature model joins it for volume/high,
which SILVER does not carry.
"""

from __future__ import annotations

import argparse
import math
from pathlib import Path

import polars as pl

from macd_screener.indicators import CANDLE_SCHEMA, add_macd


def _series(symbol: str, n: int, base: float, amp: float) -> pl.DataFrame:
    closes = [base + amp * math.sin(i / 9.0) + i * 0.05 for i in range(n)]
    return pl.DataFrame(
        {
            "symbol": [symbol] * n,
            "interval": [1440] * n,
            "open_time": [1_700_000_000 + i * 86400 for i in range(n)],
            "open": closes,
            "high": [c * 1.01 for c in closes],
            "low": [c * 0.99 for c in closes],
            "close": closes,
            "vwap": closes,
            "volume": [1.0] * n,
            "count": [1] * n,
            "source": ["sample"] * n,
        },
        schema_overrides=CANDLE_SCHEMA,
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/silver/candles_macd.parquet")
    ap.add_argument("--bronze-out", default="data/bronze/candles.parquet")
    ap.add_argument("--rows", type=int, default=120)
    args = ap.parse_args()

    frame = pl.concat(
        [
            _series("BTC/USD", args.rows, 60000, 4000),
            _series("ETH/USD", args.rows, 3000, 300),
        ]
    )
    silver = add_macd(frame)

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    silver.write_parquet(out)
    print(f"wrote {silver.height} SILVER rows -> {out}")

    bronze_out = Path(args.bronze_out)
    bronze_out.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(bronze_out)
    print(f"wrote {frame.height} BRONZE rows -> {bronze_out}")


if __name__ == "__main__":
    main()
