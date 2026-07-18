"""Realtime ingestion: Kraken WebSocket v2 OHLC -> Redpanda (Avro).

Subscribes to the Kraken public ``ohlc`` channel for the configured universe and
publishes each candle to the ``candles`` topic, serialised as Avro against the
Schema Registry (``schemas/candle.avsc``).

Streaming-edge hardening (plan design decision #7):
  * **Avro + Schema Registry** — schema evolution / governance on the wire.
  * **Contract validation at the boundary** — candles failing sanity checks
    (bad OHLC ordering, non-positive prices, out-of-range interval) are routed to
    a **dead-letter queue** topic instead of corrupting BRONZE.

Docs: https://docs.kraken.com/api/docs/websocket-v2/ohlc

Run: python -m ingestion.ws_producer
Requires: confluent-kafka[avro], websockets  (installed in the ingestion image).
"""

from __future__ import annotations

import asyncio
import json
import os
from dataclasses import dataclass
from datetime import UTC

from macd_screener.config import load_universe

KRAKEN_WS = "wss://ws.kraken.com/v2"
CANDLES_TOPIC = os.environ.get("CANDLES_TOPIC", "candles")
DLQ_TOPIC = os.environ.get("DLQ_TOPIC", "candles.dlq")


@dataclass
class ValidationResult:
    ok: bool
    reason: str = ""


def validate_candle(c: dict) -> ValidationResult:
    """Boundary contract check. Anything false-y here goes to the DLQ, not BRONZE."""
    try:
        o, h, lo, cl = float(c["open"]), float(c["high"]), float(c["low"]), float(c["close"])
    except (KeyError, TypeError, ValueError) as exc:
        return ValidationResult(False, f"unparseable OHLC: {exc}")
    if min(o, h, lo, cl) <= 0:
        return ValidationResult(False, "non-positive price")
    if h < max(o, cl) or lo > min(o, cl) or h < lo:
        return ValidationResult(False, "inconsistent OHLC ordering")
    if int(c.get("interval", 0)) <= 0:
        return ValidationResult(False, "non-positive interval")
    if int(c.get("open_time", 0)) <= 0:
        return ValidationResult(False, "missing/invalid open_time")
    return ValidationResult(True)


def _iso_to_unix(s: str) -> int:
    """Parse a Kraken RFC3339 timestamp (nanosecond precision) to unix seconds.

    Candle boundaries are whole minutes, so truncating fractional seconds is
    lossless here. Python's fromisoformat chokes on 9-digit fractions, so we
    parse the whole-second prefix as UTC.
    """
    from datetime import datetime

    prefix = s.split(".")[0].rstrip("Z")
    return int(datetime.strptime(prefix, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp())


def _to_candle(symbol: str, interval: int, row: dict) -> dict:
    """Map a Kraken WS v2 ohlc row to our canonical candle dict.

    Kraken v2 field names verified against the live feed: ``interval_begin`` is
    the candle start (ISO string), ``trades`` is the trade count. There is no
    "closed" flag — closure is derived by rollover in :func:`run`.
    """
    return {
        "symbol": symbol,
        "interval": interval,
        "open_time": _iso_to_unix(row["interval_begin"]),
        "open": float(row["open"]),
        "high": float(row["high"]),
        "low": float(row["low"]),
        "close": float(row["close"]),
        "vwap": float(row.get("vwap", row["close"])),
        "volume": float(row.get("volume", 0.0)),
        "count": int(row.get("trades", 0)),
        "source": "kraken-ws",
        "closed": True,  # only rolled-over (final) candles are emitted
    }


class CandlePublisher:
    """Thin wrapper around a confluent-kafka AvroProducer + a JSON DLQ producer.

    Kept behind an interface so the async WS loop stays testable and the Kafka
    dependency is imported lazily (not needed for unit tests of validation).
    """

    def __init__(self) -> None:
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer

        broker = os.environ["KAFKA_BROKER"]
        sr_url = os.environ["SCHEMA_REGISTRY_URL"]
        with open(os.environ.get("CANDLE_AVSC", "schemas/candle.avsc")) as fh:
            schema_str = fh.read()

        self._sr = SchemaRegistryClient({"url": sr_url})
        self._avro = AvroSerializer(self._sr, schema_str)
        self._producer = Producer({"bootstrap.servers": broker})

    def publish(self, candle: dict) -> None:
        from confluent_kafka.serialization import MessageField, SerializationContext

        payload = self._avro(candle, SerializationContext(CANDLES_TOPIC, MessageField.VALUE))
        self._producer.produce(CANDLES_TOPIC, key=candle["symbol"].encode(), value=payload)
        self._producer.poll(0)

    def publish_dlq(self, raw: dict, reason: str) -> None:
        self._producer.produce(
            DLQ_TOPIC,
            value=json.dumps({"reason": reason, "raw": raw}).encode(),
        )
        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush(5)


def _default_connect():
    import websockets

    return websockets.connect(KRAKEN_WS, ping_interval=20)


async def run(publisher: CandlePublisher | None = None, ws_connect=None) -> None:
    """Consume the Kraken OHLC stream and publish candles.

    ``ws_connect`` is a zero-arg callable returning an async-context-manager
    websocket (injected in tests); it defaults to a real Kraken connection.
    """
    universe = load_universe()
    interval_by_name = {tf.minutes for tf in universe.intraday}
    symbols = [p.symbol for p in universe.pairs]
    publisher = publisher or CandlePublisher()
    ws_connect = ws_connect or _default_connect

    # In-progress candle per (symbol, interval). A candle is final (closed) once a
    # later interval_begin arrives for the same series -> emit-on-rollover.
    current: dict[tuple[str, int], dict] = {}

    def _emit(candle: dict) -> None:
        result = validate_candle(candle)
        if result.ok:
            publisher.publish(candle)
        else:
            publisher.publish_dlq(candle, result.reason)

    async with ws_connect() as ws:
        for minutes in sorted(interval_by_name):
            await ws.send(
                json.dumps(
                    {
                        "method": "subscribe",
                        "params": {"channel": "ohlc", "symbol": symbols, "interval": minutes},
                    }
                )
            )

        async for raw in ws:
            msg = json.loads(raw)
            if msg.get("channel") != "ohlc" or "data" not in msg:
                continue
            for row in msg["data"]:
                candle = _to_candle(row["symbol"], int(row["interval"]), row)
                key = (candle["symbol"], candle["interval"])
                prev = current.get(key)
                if prev is not None and candle["open_time"] > prev["open_time"]:
                    _emit(prev)  # previous candle just closed
                current[key] = candle  # latest state of the in-progress candle

    publisher.flush()


async def run_forever(
    publisher: CandlePublisher | None = None,
    ws_connect=None,
    max_backoff: float = 60.0,
    max_restarts: int | None = None,
) -> None:
    """Supervise :func:`run`, reconnecting with exponential backoff.

    Kraken drops long-lived WebSocket connections (and networks blip), so a
    single ``run()`` will eventually raise ``ConnectionClosedError``. Without a
    supervisor the producer just dies and the stream silently stops. On each
    reconnect the in-progress candle state resets, which is safe: candles are
    keyed by ``(symbol, interval, open_time)`` and de-duplicated downstream.

    ``max_restarts`` bounds the loop for tests; ``None`` means run forever.
    """
    publisher = publisher or CandlePublisher()
    backoff = 1.0
    restarts = 0
    while True:
        try:
            await run(publisher=publisher, ws_connect=ws_connect)
            backoff = 1.0  # clean exit -> reset backoff
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - supervisor must not die
            print(
                f"[ws_producer] stream error: {type(exc).__name__}: {exc}; "
                f"reconnecting in {backoff:.0f}s"
            )
            publisher.flush()
        restarts += 1
        if max_restarts is not None and restarts >= max_restarts:
            return
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, max_backoff)


if __name__ == "__main__":
    asyncio.run(run_forever())
