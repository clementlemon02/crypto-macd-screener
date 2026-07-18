"""Replay a historical candle series into Kafka as Avro — for deterministic
verification of the streaming MACD job.

Live 1m candles are too few to warm up MACD (needs 26+), so this fetches a long
daily series from Kraken and publishes it (in chronological order) to a topic the
Spark stream consumes. The stream's per-candle MACD output can then be compared
against the batch reference for an exact-match correctness proof.

Usage:
    KAFKA_BROKER=localhost:19092 SCHEMA_REGISTRY_URL=http://localhost:8081 \
    python -m scripts.replay_to_kafka --symbol BTC/USD --topic candles.replay
"""

from __future__ import annotations

import argparse
import os

from macd_screener.config import load_universe
from macd_screener.kraken import fetch_ohlc


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbol", default="BTC/USD")
    ap.add_argument("--interval", type=int, default=1440)
    ap.add_argument("--topic", default="candles.replay")
    args = ap.parse_args()

    os.environ["CANDLES_TOPIC"] = args.topic  # CandlePublisher reads this
    from ingestion.ws_producer import CandlePublisher

    universe = load_universe()
    pair = next(p for p in universe.pairs if p.symbol == args.symbol)
    candles = fetch_ohlc(pair.rest_pair, args.interval, symbol=pair.symbol)
    candles.sort(key=lambda c: c.open_time)

    pub = CandlePublisher()
    for c in candles:
        pub.publish(c.as_dict())
    remaining = pub._producer.flush(15)
    print(f"replayed {len(candles)} {args.symbol} candles -> {args.topic} ({remaining} unflushed)")


if __name__ == "__main__":
    main()
