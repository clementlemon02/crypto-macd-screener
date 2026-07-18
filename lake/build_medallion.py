"""Build the BRONZE -> SILVER -> GOLD medallion in the Iceberg lakehouse (Spark).

Completes the two-tier design: the lakehouse holds the full medallion (system of
record + analytics), while Timescale keeps only the hot serving slice.

  BRONZE  lake.bronze.candles         raw OHLCV candles, append-only/immutable
  SILVER  lake.silver.candles_macd    deduped candles + EMA/MACD/histogram
  GOLD    lake.gold.signals           one row per detected signal event
          lake.gold.screener_latest   latest state per (symbol, interval)

Two design decisions from the plan are implemented here:

* **Idempotency via Iceberg MERGE** (decision #5). BRONZE merges insert-only on
  the natural key ``(symbol, interval, open_time)`` so re-running never
  duplicates or mutates history; SILVER merges upsert so recomputed indicators
  overwrite cleanly. Re-running this job is a no-op on unchanged input.
* **Recursive math in code, set-based logic in SQL** (decision #3). The EMA/MACD
  comes from ``macd_screener.core`` via ``applyInPandas`` — the *same* kernel the
  Polars batch, the Spark stream and the unit tests use — while signal detection
  is window-function SQL, matching dbt ``gold_signals`` exactly.

Run (inside the spark container, with the Nessie/Iceberg catalog configured):
    spark-submit ... /app/lake/build_medallion.py --bronze-src /app/data/bronze
"""

from __future__ import annotations

import argparse

CATALOG = "lake"


def _silver_schema():
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("symbol", StringType()),
            StructField("interval", IntegerType()),
            StructField("open_time", LongType()),
            StructField("close", DoubleType()),
            StructField("macd", DoubleType()),
            StructField("signal", DoubleType()),
            StructField("hist", DoubleType()),
        ]
    )


def _macd_group(pdf):
    """Apply the shared MACD kernel to one (symbol, interval) series."""
    import pandas as pd

    from macd_screener.core import macd

    pdf = pdf.sort_values("open_time")
    closes = pdf["close"].astype(float).tolist()
    macd_line, signal_line, hist = macd(closes)
    # Build from lists so warm-up values stay Python None -> Arrow null (not NaN).
    return pd.DataFrame(
        {
            "symbol": pdf["symbol"].tolist(),
            "interval": pdf["interval"].astype(int).tolist(),
            "open_time": pdf["open_time"].astype("int64").tolist(),
            "close": closes,
            "macd": macd_line,
            "signal": signal_line,
            "hist": hist,
        }
    )


def build_bronze(spark, bronze_src: str) -> int:
    """Land raw candles into Iceberg BRONZE (insert-only MERGE)."""
    raw = spark.read.parquet(bronze_src).select(
        "symbol",
        "interval",
        "open_time",
        "open",
        "high",
        "low",
        "close",
        "vwap",
        "volume",
        "count",
        "source",
    )
    raw.createOrReplaceTempView("bronze_updates")

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.bronze")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.bronze.candles (
            symbol string, interval int, open_time bigint,
            open double, high double, low double, close double,
            vwap double, volume double, count bigint, source string
        ) USING iceberg
        PARTITIONED BY (symbol, interval)
    """)
    # BRONZE is immutable: only insert rows we have never seen.
    spark.sql(f"""
        MERGE INTO {CATALOG}.bronze.candles t
        USING bronze_updates s
        ON t.symbol = s.symbol AND t.interval = s.interval AND t.open_time = s.open_time
        WHEN NOT MATCHED THEN INSERT *
    """)
    return spark.table(f"{CATALOG}.bronze.candles").count()


def build_silver(spark) -> int:
    """Compute indicators from BRONZE into Iceberg SILVER (upsert MERGE)."""
    bronze = spark.table(f"{CATALOG}.bronze.candles").select(
        "symbol", "interval", "open_time", "close"
    )
    silver = bronze.groupBy("symbol", "interval").applyInPandas(
        _macd_group, schema=_silver_schema()
    )
    silver.createOrReplaceTempView("silver_updates")

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.silver")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.silver.candles_macd (
            symbol string, interval int, open_time bigint, close double,
            macd double, signal double, hist double
        ) USING iceberg
        PARTITIONED BY (symbol, interval)
    """)
    spark.sql(f"""
        MERGE INTO {CATALOG}.silver.candles_macd t
        USING silver_updates s
        ON t.symbol = s.symbol AND t.interval = s.interval AND t.open_time = s.open_time
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    return spark.table(f"{CATALOG}.silver.candles_macd").count()


def build_gold(spark) -> tuple[int, int]:
    """Detect signals + build the screener mart from SILVER.

    GOLD is fully derived, so it is rebuilt (createOrReplace) rather than merged.
    Detection mirrors dbt gold_signals: crossovers need macd AND signal defined,
    zero-crosses depend on macd only, and UNION ALL (not CASE) so a candle that is
    both a crossover and a zero-cross emits both rows.
    """
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.gold")
    silver_tbl = f"{CATALOG}.silver.candles_macd"

    spark.sql(f"""
        select symbol, interval, open_time, close, macd, signal,
               macd - signal as diff,
               lag(macd - signal) over (
                   partition by symbol, interval order by open_time
               ) as prev_diff
        from {silver_tbl}
        where macd is not null and signal is not null
    """).createOrReplaceTempView("cross_w")

    spark.sql(f"""
        select symbol, interval, open_time, close, macd, signal,
               lag(macd) over (
                   partition by symbol, interval order by open_time
               ) as prev_macd
        from {silver_tbl}
        where macd is not null
    """).createOrReplaceTempView("zero_w")

    signals = spark.sql("""
        select md5(concat_ws('|', symbol, cast(interval as string),
                             cast(open_time as string), signal_type)) as signal_id, *
        from (
            select symbol, interval, open_time, close, macd, signal,
                   'bullish_crossover' as signal_type
            from cross_w where prev_diff <= 0 and diff > 0
            union all
            select symbol, interval, open_time, close, macd, signal, 'bearish_crossover'
            from cross_w where prev_diff >= 0 and diff < 0
            union all
            select symbol, interval, open_time, close, macd, signal, 'zero_cross_up'
            from zero_w where prev_macd <= 0 and macd > 0
            union all
            select symbol, interval, open_time, close, macd, signal, 'zero_cross_down'
            from zero_w where prev_macd >= 0 and macd < 0
        ) s
    """)
    signals.writeTo(f"{CATALOG}.gold.signals").createOrReplace()

    screener = spark.sql(f"""
        with latest_candle as (
            select * from (
                select *, row_number() over (
                    partition by symbol, interval order by open_time desc
                ) rn
                from {silver_tbl} where macd is not null and signal is not null
            ) t where rn = 1
        ),
        latest_signal as (
            select * from (
                select symbol, interval, open_time as signal_time, signal_type,
                       row_number() over (
                           partition by symbol, interval order by open_time desc
                       ) rn
                from {CATALOG}.gold.signals
            ) t where rn = 1
        )
        select c.symbol, c.interval, c.open_time as as_of_time, c.close,
               c.macd, c.signal, c.hist,
               case when c.hist >= 0 then 'up' else 'down' end as momentum,
               s.signal_type as last_signal_type, s.signal_time as last_signal_time
        from latest_candle c
        left join latest_signal s on c.symbol = s.symbol and c.interval = s.interval
    """)
    screener.writeTo(f"{CATALOG}.gold.screener_latest").createOrReplace()
    return (
        spark.table(f"{CATALOG}.gold.signals").count(),
        spark.table(f"{CATALOG}.gold.screener_latest").count(),
    )


def main() -> None:
    ap = argparse.ArgumentParser(description="Build the Iceberg medallion")
    ap.add_argument("--bronze-src", default="/app/data/bronze", help="raw candle parquet root")
    ap.add_argument(
        "--full-refresh",
        action="store_true",
        help="drop and rebuild all medallion tables (otherwise MERGE incrementally)",
    )
    args = ap.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("macd-medallion").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    if args.full_refresh:
        for tbl in (
            "bronze.candles",
            "silver.candles_macd",
            "gold.signals",
            "gold.screener_latest",
        ):
            spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{tbl}")
        print("full refresh: dropped medallion tables")

    n_bronze = build_bronze(spark, args.bronze_src)
    n_silver = build_silver(spark)
    n_signals, n_screener = build_gold(spark)

    print(
        f"MEDALLION bronze={n_bronze} silver={n_silver} "
        f"gold_signals={n_signals} gold_screener={n_screener}"
    )
    spark.sql(f"select * from {CATALOG}.gold.screener_latest order by symbol").show(truncate=False)


if __name__ == "__main__":
    main()
