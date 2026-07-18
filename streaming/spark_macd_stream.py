"""Realtime MACD via Spark Structured Streaming.

Consumes Avro candles from Redpanda, maintains **per-symbol EMA state** across
micro-batches with ``applyInPandasWithState``, and writes candles-with-indicators
to Iceberg SILVER (sink configurable: iceberg | parquet | console).

The stateful math is delegated to ``macd_screener.core.IncrementalMACD`` — the
identical code the Polars batch and the unit tests use — so a candle processed by
the stream yields the same MACD it would in batch (no train/serve skew); this is
asserted exactly in tests and was verified end to end against Kafka.

EMA state persists across micro-batches via Spark's checkpointed keyed state. Set
``SEED_SOURCE`` to a backfill table/path to **warm-start** it: history is folded
through the same kernel on the driver and broadcast, so the first live candle emits
a real MACD instead of ~34 candles of NULLs. Verified to match a batch run exactly.
Without a seed the stream still warms up naturally (MACD stays NULL until ready, so
no signal can fire on a cold EMA).

The Iceberg sink's ``foreachBatch`` also upserts each micro-batch into the
Timescale hot serving table when ``TIMESCALE_JDBC`` is set (staging table +
``INSERT ... ON CONFLICT``, since Spark's JDBC writer can only INSERT). That keeps
the dashboard fresh at stream latency; the batch ``serving.publish_to_timescale``
step remains the path for the dbt GOLD marts.

Run (inside the spark image):
    spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,\
        org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
        streaming/spark_macd_stream.py
"""

from __future__ import annotations

import json
import os

# NOTE: pyspark imports are deferred to main() so this module imports cleanly in
# environments without Spark (e.g. the unit-test venv importing the kernel).

CANDLES_TOPIC = os.environ.get("CANDLES_TOPIC", "candles")
CHECKPOINT = os.environ.get("SPARK_CHECKPOINT", "/tmp/checkpoints/macd")
ICEBERG_SILVER = os.environ.get("ICEBERG_SILVER", "lake.silver.candles_macd")


def _output_schema():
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


def make_macd_state_fn(seed: dict | None = None):
    """Build the applyInPandasWithState handler, optionally warm-seeded.

    ``seed`` maps ``(symbol, interval)`` -> ``{"state": <IncrementalMACD state>,
    "last_ts": int}`` derived from the REST backfill. When a key has no Spark
    state yet (first run, or a new symbol), we restore that warm state instead of
    starting cold — so live signals are trustworthy from the first candle rather
    than after ~34 warm-up candles.
    """
    seed = seed or {}

    def macd_state_fn(key, pdfs, state):
        """One EMA state per (symbol, interval), carried across micro-batches."""
        import pandas as pd

        from macd_screener.core import IncrementalMACD

        if state.exists:
            inc = IncrementalMACD.from_state(json.loads(state.get[0]))
            last_ts = state.get[1]
        else:
            warm = seed.get((key[0], int(key[1])))
            if warm is not None:
                inc = IncrementalMACD.from_state(warm["state"])
                last_ts = warm["last_ts"]
            else:
                inc = IncrementalMACD()
                last_ts = -1

        out_rows = []
        for pdf in pdfs:
            pdf = pdf.sort_values("open_time")
            for row in pdf.itertuples(index=False):
                if row.open_time <= last_ts:
                    continue  # idempotent: skip candles already folded into state
                macd_v, signal_v, hist_v = inc.update(float(row.close))
                last_ts = int(row.open_time)
                out_rows.append(
                    {
                        "symbol": row.symbol,
                        "interval": int(row.interval),
                        "open_time": int(row.open_time),
                        "close": float(row.close),
                        "macd": macd_v,
                        "signal": signal_v,
                        "hist": hist_v,
                    }
                )

        state.update((json.dumps(inc.to_state()), last_ts))
        if out_rows:
            yield pd.DataFrame(out_rows)

    return macd_state_fn


def build_seed(spark, source: str) -> dict:
    """Load backfill history and fold it into warm EMA state per (symbol, interval).

    ``source`` is an Iceberg table identifier or a Parquet path holding candles
    (``symbol, interval, open_time, close``). Runs on the driver; the resulting
    dict is small (a few floats per series) and closes over the state handler.
    """
    from macd_screener.core import IncrementalMACD

    reader = spark.read.format("iceberg").load if source.count(".") == 2 else spark.read.parquet
    history = reader(source).select("symbol", "interval", "open_time", "close").collect()

    by_key: dict[tuple[str, int], list] = {}
    for row in history:
        by_key.setdefault((row["symbol"], int(row["interval"])), []).append(
            (int(row["open_time"]), float(row["close"]))
        )

    seed = {}
    for key, rows in by_key.items():
        rows.sort()
        inc = IncrementalMACD.from_history([c for _, c in rows])
        seed[key] = {"state": inc.to_state(), "last_ts": rows[-1][0]}
    print(f"seeded warm EMA state for {len(seed)} series from {source}")
    return seed


def upsert_timescale(spark, batch_df) -> int:
    """Upsert one micro-batch into the Timescale hot serving table.

    Spark's JDBC writer can only INSERT, which would violate the primary key on
    replay, so this does the standard two-step: land the batch in a staging table,
    then run a real ``INSERT ... ON CONFLICT DO UPDATE`` over it. That keeps the
    hot path idempotent, matching the batch publish step.

    Configured by ``TIMESCALE_JDBC``; skipped entirely when unset.
    """
    jdbc = os.environ.get("TIMESCALE_JDBC")
    if not jdbc:
        return 0

    user = os.environ.get("PG_USER", "macd")
    password = os.environ.get("PG_PASSWORD", "macd")
    staging = os.environ.get("TIMESCALE_STAGING", "candles_macd_staging")
    props = {"user": user, "password": password, "driver": "org.postgresql.Driver"}

    rows = batch_df.select("symbol", "interval", "open_time", "close", "macd", "signal", "hist")
    rows.write.jdbc(jdbc, staging, mode="overwrite", properties=props)

    conn = spark._sc._jvm.java.sql.DriverManager.getConnection(jdbc, user, password)
    try:
        stmt = conn.createStatement()
        stmt.execute(f"""
            INSERT INTO candles_macd (symbol, interval, open_time, ts, close, macd, signal, hist)
            SELECT symbol, interval, open_time, to_timestamp(open_time),
                   close, macd, signal, hist
            FROM {staging}
            ON CONFLICT (symbol, interval, ts) DO UPDATE SET
              close = EXCLUDED.close, macd = EXCLUDED.macd,
              signal = EXCLUDED.signal, hist = EXCLUDED.hist
        """)
        stmt.close()
    finally:
        conn.close()
    return rows.count()


def main() -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql.avro.functions import from_avro
    from pyspark.sql.functions import col
    from pyspark.sql.streaming.state import GroupStateTimeout
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    spark = (
        SparkSession.builder.appName("macd-stream")
        .config(
            "spark.sql.streaming.stateStore.providerClass",
            "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Warm-start: fold backfill history into EMA state so the first live candle
    # emits a real MACD instead of ~34 candles of NULLs. Optional — without it the
    # stream still warms up naturally, just more slowly.
    seed_source = os.environ.get("SEED_SOURCE")
    seed = build_seed(spark, seed_source) if seed_source else {}

    with open(os.environ.get("CANDLE_AVSC", "schemas/candle.avsc")) as fh:
        avro_schema = fh.read()

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BROKER"])
        .option("subscribe", CANDLES_TOPIC)
        .option("startingOffsets", os.environ.get("STARTING_OFFSETS", "latest"))
        .load()
    )

    # Strip the 5-byte Confluent wire header before Avro decode.
    from pyspark.sql.functions import expr

    candles = (
        raw.select(expr("substring(value, 6, length(value)-5)").alias("payload"))
        .select(from_avro(col("payload"), avro_schema).alias("c"))
        .select("c.*")
    )

    state_schema = StructType(
        [
            StructField("state_json", StringType()),
            StructField("last_ts", LongType()),
        ]
    )

    enriched = candles.groupBy("symbol", "interval").applyInPandasWithState(
        make_macd_state_fn(seed),
        outputStructType=_output_schema(),
        stateStructType=state_schema,
        outputMode="append",
        timeoutConf=GroupStateTimeout.NoTimeout,
    )

    # Sink is configurable so the same job serves prod (Iceberg SILVER) and a
    # lightweight, assertable verification run (parquet/console).
    # TRIGGER=availableNow drains the topic once then stops (deterministic
    # verification); the default keeps the query running live.
    sink = os.environ.get("SINK", "iceberg")
    writer = enriched.writeStream.outputMode("append").option("checkpointLocation", CHECKPOINT)
    if os.environ.get("TRIGGER") == "availableNow":
        writer = writer.trigger(availableNow=True)

    if sink == "iceberg":
        # foreachBatch: each micro-batch is a normal DataFrame, so its batch write
        # does the columnar->row conversion that Iceberg's *streaming* writer can't
        # do against applyInPandasWithState output. (The Timescale hot upsert would
        # also hook in here — see the TODO in the module docstring.)
        namespace = ICEBERG_SILVER.rsplit(".", 1)[0]
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {ICEBERG_SILVER} ("
            "symbol string, interval int, open_time bigint, close double, "
            "macd double, signal double, hist double) USING iceberg"
        )

        def _write_batch(batch_df, _epoch_id):
            batch_df.persist()  # read twice: Iceberg SILVER + the Timescale hot upsert
            try:
                # MERGE, not append: a replayed candle (or one the batch medallion
                # already wrote) must not create a duplicate grain. Blind append
                # here previously produced 42 duplicate rows in SILVER.
                batch_df.createOrReplaceTempView("stream_updates")
                spark.sql(f"""
                    MERGE INTO {ICEBERG_SILVER} t
                    USING stream_updates s
                    ON t.symbol = s.symbol AND t.interval = s.interval
                       AND t.open_time = s.open_time
                    WHEN MATCHED THEN UPDATE SET *
                    WHEN NOT MATCHED THEN INSERT *
                """)
                n = upsert_timescale(spark, batch_df)
                if n:
                    print(f"[stream] upserted {n} rows to Timescale hot table")
            finally:
                batch_df.unpersist()

        query = writer.foreachBatch(_write_batch).start()
    elif sink == "parquet":
        query = (
            writer.format("parquet")
            .option("path", os.environ.get("PARQUET_SINK_PATH", "/app/data/stream_silver"))
            .start()
        )
    elif sink == "console":
        query = writer.format("console").option("numRows", 50).start()
    else:
        raise ValueError(f"unknown SINK {sink!r}")

    query.awaitTermination()


if __name__ == "__main__":
    main()
