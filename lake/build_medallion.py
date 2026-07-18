"""Build the BRONZE -> SILVER -> GOLD medallion in the Iceberg lakehouse (Spark).

Completes the two-tier design: the lakehouse holds the full medallion (system of
record + analytics), while Timescale keeps only the hot serving slice.

  BRONZE  lake.bronze.candles         raw OHLCV candles, append-only/immutable
  SILVER  lake.silver.candles_macd    deduped candles + EMA/MACD/histogram
GOLD is **not** built here: dbt owns it (``dbt build --target spark`` ->
``lake.gold.gold_signals`` / ``lake.gold.gold_screener_latest``). That split is
deliberate — the recursive EMA needs the Python kernel, the set-based signal
detection belongs in dbt SQL (plan decision #3).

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

    print(f"MEDALLION bronze={n_bronze} silver={n_silver} (GOLD is built by dbt: `make dbt-lake`)")


if __name__ == "__main__":
    main()
