"""Publish dbt GOLD/SILVER marts -> Timescale serving tables (idempotent).

In the full stack this is the Dagster "publish" asset, run after `dbt build`. It
reads the dbt-built marts (from the DuckDB warehouse on the local target; from
Iceberg via DuckDB/Spark on the lakehouse target) and upserts them into Timescale:

  * candles_macd    <- hot window of SILVER (recent candles-with-indicators)
  * signals         <- GOLD gold_signals
  * screener_latest <- GOLD gold_screener_latest (the dashboard's main view)

All writes are upserts keyed on natural/surrogate keys, so re-running is safe
(at-least-once publish, exactly-once effect). Verified by publishing twice and
asserting row counts are stable.

Run: python -m serving.publish_to_timescale --hot-window 500
"""

from __future__ import annotations

import argparse
import os

import duckdb
import psycopg


def _dsn() -> str:
    return os.environ.get(
        "TIMESCALE_DSN",
        "host=localhost port=5432 dbname=macd user=macd password=macd",
    )


def _fetch(duck: duckdb.DuckDBPyConnection, sql: str) -> list[dict]:
    cur = duck.execute(sql)
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]


def _upsert_candles(cur, rows: list[dict]) -> None:
    cur.executemany(
        """
        INSERT INTO candles_macd (symbol, interval, open_time, ts, close, macd, signal, hist)
        VALUES (%(symbol)s, %(interval)s, %(open_time)s, to_timestamp(%(open_time)s),
                %(close)s, %(macd)s, %(signal)s, %(hist)s)
        ON CONFLICT (symbol, interval, ts) DO UPDATE SET
          close = EXCLUDED.close, macd = EXCLUDED.macd,
          signal = EXCLUDED.signal, hist = EXCLUDED.hist
        """,
        rows,
    )


def _upsert_signals(cur, rows: list[dict]) -> None:
    cur.executemany(
        """
        INSERT INTO signals
          (signal_id, symbol, interval, open_time, ts, signal_type, close, macd, signal)
        VALUES (%(signal_id)s, %(symbol)s, %(interval)s, %(open_time)s,
                to_timestamp(%(open_time)s), %(signal_type)s, %(close)s, %(macd)s, %(signal)s)
        ON CONFLICT (signal_id) DO NOTHING
        """,
        rows,
    )


def _upsert_screener(cur, rows: list[dict]) -> None:
    cur.executemany(
        """
        INSERT INTO screener_latest
          (symbol, interval, as_of_time, close, macd, signal, hist,
           momentum, last_signal_type, last_signal_time)
        VALUES (%(symbol)s, %(interval)s, %(as_of_time)s, %(close)s, %(macd)s, %(signal)s,
                %(hist)s, %(momentum)s, %(last_signal_type)s, %(last_signal_time)s)
        ON CONFLICT (symbol, interval) DO UPDATE SET
          as_of_time = EXCLUDED.as_of_time, close = EXCLUDED.close,
          macd = EXCLUDED.macd, signal = EXCLUDED.signal, hist = EXCLUDED.hist,
          momentum = EXCLUDED.momentum, last_signal_type = EXCLUDED.last_signal_type,
          last_signal_time = EXCLUDED.last_signal_time
        """,
        rows,
    )


def main() -> None:
    ap = argparse.ArgumentParser(description="Publish GOLD marts -> Timescale")
    ap.add_argument("--duckdb", default=os.environ.get("DBT_DUCKDB_PATH", "data/warehouse.duckdb"))
    ap.add_argument(
        "--hot-window",
        type=int,
        default=500,
        help="candles per (symbol, interval) to keep hot in Timescale",
    )
    args = ap.parse_args()

    duck = duckdb.connect(args.duckdb, read_only=True)
    candles = _fetch(
        duck,
        f"""
        SELECT symbol, interval, open_time, close, macd, signal, hist FROM (
            SELECT *, row_number() OVER (
                PARTITION BY symbol, interval ORDER BY open_time DESC
            ) AS rn
            FROM silver_candles_macd WHERE macd IS NOT NULL
        ) WHERE rn <= {args.hot_window}
        """,
    )
    signals = _fetch(
        duck,
        "SELECT signal_id, symbol, interval, open_time, signal_type, "
        "close, macd, signal FROM gold_signals",
    )
    screener = _fetch(duck, "SELECT * FROM gold_screener_latest")
    duck.close()

    with psycopg.connect(_dsn()) as conn, conn.cursor() as cur:
        _upsert_candles(cur, candles)
        _upsert_signals(cur, signals)
        _upsert_screener(cur, screener)
        conn.commit()

    print(
        f"Published to Timescale: candles={len(candles)} signals={len(signals)} "
        f"screener={len(screener)}"
    )


if __name__ == "__main__":
    main()
