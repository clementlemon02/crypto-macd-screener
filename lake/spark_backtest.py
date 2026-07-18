"""Distributed MACD signal backtest (Spark) -> GOLD backtest tables.

This is the workload that justifies Spark as a *distributed* engine in this
project (plan design decision #6): evaluating signal quality over the full
history x universe x timeframes, which is the one place the data volume can
actually grow without bound.

What it does
------------
1. Reads SILVER (candles + MACD) from Iceberg or Parquet.
2. Detects MACD signals with window functions — the same crossover semantics as
   ``dbt gold_signals`` / ``macd_screener.core.detect_signals``: bullish/bearish
   crossovers of ``macd - signal``, plus zero-line crosses of ``macd``.
3. Joins each signal to its **forward returns** at several horizons using
   ``LEAD(close, h)`` over the per-series window.
4. Labels each signal a win/loss (a bearish signal "wins" when price falls) and
   aggregates win-rate / mean return per (symbol, signal_type, horizon).

Outputs two GOLD tables:
  * ``gold_backtest_signals`` — one row per (signal, horizon): forward return + win flag.
    These doubles as the **labels** for the Phase 5 ML extension.
  * ``gold_backtest_summary`` — win-rate, mean/median return, sample count.

Run (inside the spark container):
    spark-submit --properties-file /tmp/empty.conf /app/lake/spark_backtest.py \
        --source parquet --input /app/data/silver/candles_macd.parquet \
        --out /app/data/gold_backtest
"""

from __future__ import annotations

import argparse
import os

# Horizons (in candles) at which forward returns are measured.
DEFAULT_HORIZONS = [1, 5, 10, 20]


def _read_silver(spark, source: str, path_or_table: str):
    """Read SILVER from the lakehouse (Iceberg) or a Parquet path."""
    if source == "iceberg":
        return spark.read.format("iceberg").load(path_or_table)
    return spark.read.parquet(path_or_table)


def build_backtest(spark, silver, horizons: list[int]):
    """Return (per-signal outcomes, aggregate summary) DataFrames."""
    silver.createOrReplaceTempView("silver")

    # Forward returns come from the *full* price series — price is independent of
    # indicator warm-up, so leads must not be computed on a filtered subset.
    lead_cols = ",\n            ".join(f"lead(close, {h}) over w as close_h{h}" for h in horizons)
    spark.sql(f"""
        select
            symbol, interval, open_time, close,
            {lead_cols}
        from silver
        window w as (partition by symbol, interval order by open_time)
    """).createOrReplaceTempView("prices")

    # Crossovers need macd AND signal defined; zero-crosses depend on macd only,
    # so they use a wider window. This mirrors dbt gold_signals and
    # macd_screener.core.detect_signals exactly.
    spark.sql("""
        select symbol, interval, open_time,
               macd - signal as diff,
               lag(macd - signal) over (
                   partition by symbol, interval order by open_time
               ) as prev_diff
        from silver
        where macd is not null and signal is not null
    """).createOrReplaceTempView("cross_w")

    spark.sql("""
        select symbol, interval, open_time, macd,
               lag(macd) over (
                   partition by symbol, interval order by open_time
               ) as prev_macd
        from silver
        where macd is not null
    """).createOrReplaceTempView("zero_w")

    # UNION ALL (not CASE): one candle can be both a crossover and a zero-cross,
    # and must emit both signal rows.
    signals = spark.sql("""
        select symbol, interval, open_time, 'bullish_crossover' as signal_type
        from cross_w where prev_diff <= 0 and diff > 0
        union all
        select symbol, interval, open_time, 'bearish_crossover'
        from cross_w where prev_diff >= 0 and diff < 0
        union all
        select symbol, interval, open_time, 'zero_cross_up'
        from zero_w where prev_macd <= 0 and macd > 0
        union all
        select symbol, interval, open_time, 'zero_cross_down'
        from zero_w where prev_macd >= 0 and macd < 0
    """)
    signals.createOrReplaceTempView("signals")

    # Unpivot horizons into tidy rows: one row per (signal, horizon).
    stack_expr = ", ".join(f"{h}, p.close_h{h}" for h in horizons)
    outcomes = spark.sql(f"""
        select
            s.symbol, s.interval, s.open_time, s.signal_type,
            p.close as entry_close,
            horizon, exit_close,
            (exit_close - p.close) / p.close as forward_return,
            case
                when s.signal_type in ('bullish_crossover', 'zero_cross_up')
                    then (exit_close - p.close) / p.close > 0
                else (exit_close - p.close) / p.close < 0
            end as win
        from signals s
        join prices p
          on s.symbol = p.symbol and s.interval = p.interval and s.open_time = p.open_time
        lateral view stack({len(horizons)}, {stack_expr}) t as horizon, exit_close
        where exit_close is not null
    """)
    outcomes.createOrReplaceTempView("outcomes")
    print(f"backtest: detected {signals.count()} raw signals")

    summary = spark.sql("""
        select
            symbol, signal_type, horizon,
            count(*)                                    as n_signals,
            avg(case when win then 1.0 else 0.0 end)    as win_rate,
            avg(forward_return)                         as mean_return,
            percentile_approx(forward_return, 0.5)      as median_return,
            stddev_samp(forward_return)                 as stddev_return
        from outcomes
        group by symbol, signal_type, horizon
    """)
    return outcomes, summary


def main() -> None:
    ap = argparse.ArgumentParser(description="Distributed MACD signal backtest")
    ap.add_argument("--source", choices=["iceberg", "parquet"], default="iceberg")
    ap.add_argument(
        "--input",
        default=os.environ.get("ICEBERG_SILVER", "lake.silver.candles_macd"),
        help="Iceberg table identifier, or a Parquet path when --source parquet",
    )
    ap.add_argument("--out", default="/app/data/gold_backtest", help="output dir (parquet)")
    ap.add_argument(
        "--iceberg-out", default=None, help="write GOLD to this Iceberg namespace instead"
    )
    ap.add_argument("--horizons", default=",".join(map(str, DEFAULT_HORIZONS)))
    args = ap.parse_args()

    from pyspark.sql import SparkSession

    horizons = [int(h) for h in args.horizons.split(",") if h.strip()]
    spark = SparkSession.builder.appName("macd-backtest").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    silver = _read_silver(spark, args.source, args.input)
    outcomes, summary = build_backtest(spark, silver, horizons)

    if args.iceberg_out:
        outcomes.writeTo(f"{args.iceberg_out}.gold_backtest_signals").createOrReplace()
        summary.writeTo(f"{args.iceberg_out}.gold_backtest_summary").createOrReplace()
    else:
        outcomes.write.mode("overwrite").parquet(f"{args.out}/signals")
        summary.write.mode("overwrite").parquet(f"{args.out}/summary")

    print(f"backtest: {outcomes.count()} signal-outcomes, {summary.count()} summary rows")
    print("Top win-rates (n>=10):")
    summary.filter("n_signals >= 10").orderBy(summary.win_rate.desc()).show(10, truncate=False)


if __name__ == "__main__":
    main()
