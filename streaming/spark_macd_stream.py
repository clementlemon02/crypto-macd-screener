"""Realtime MACD via Spark Structured Streaming.

Consumes Avro candles from Redpanda, maintains **per-symbol EMA state** across
micro-batches with ``applyInPandasWithState``, and writes candles-with-indicators
to Iceberg SILVER (sink configurable: iceberg | parquet | console).

The stateful math is delegated to ``macd_screener.core.IncrementalMACD`` — the
identical code the Polars batch and the unit tests use — so a candle processed by
the stream yields the same MACD it would in batch (no train/serve skew); this is
asserted exactly in tests and was verified end to end against Kafka.

EMA state persists across micro-batches via Spark's checkpointed keyed state and
warms up naturally: MACD/signal stay NULL until enough candles have arrived, so no
signal can fire on a cold EMA.

TODO (not yet implemented, see README roadmap):
  * seed the initial EMA state from the REST backfill so a cold start is instantly
    warm rather than waiting ~34 candles (``IncrementalMACD.from_state`` supports it);
  * upsert the hot window to Timescale from ``foreachBatch``. Timescale is currently
    populated by the separate ``serving.publish_to_timescale`` step.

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


def macd_state_fn(key, pdfs, state):
    """applyInPandasWithState handler — one EMA state per (symbol, interval).

    ``key`` is (symbol, interval); ``pdfs`` is an iterator of pandas frames of new
    candles for that key; ``state`` persists the serialised IncrementalMACD across
    micro-batches. We sort by open_time, fold each close through the kernel, and
    yield rows with indicators attached.
    """
    import pandas as pd

    from macd_screener.core import IncrementalMACD

    if state.exists:
        inc = IncrementalMACD.from_state(json.loads(state.get[0]))
        last_ts = state.get[1]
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
        macd_state_fn,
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
            batch_df.writeTo(ICEBERG_SILVER).append()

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
