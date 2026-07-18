"""Tests for the streaming boundary: contract validation + DLQ routing.

No Kafka needed — the WS loop is exercised with a fake publisher and a fake
websocket, so CI verifies that malformed candles are quarantined to the DLQ
instead of reaching BRONZE, and that the running (unclosed) candle is skipped.
"""

from __future__ import annotations

import asyncio
import json

from ingestion.ws_producer import run, run_forever, validate_candle


def _good(**over):
    c = {
        "symbol": "BTC/USD",
        "interval": 1,
        "open_time": 1_700_000_000,
        "open": 100.0,
        "high": 110.0,
        "low": 95.0,
        "close": 105.0,
        "vwap": 104.0,
        "volume": 1.0,
        "count": 3,
        "source": "kraken-ws",
        "closed": True,
    }
    c.update(over)
    return c


def test_validate_accepts_good_candle():
    assert validate_candle(_good()).ok


def test_validate_rejects_bad_ohlc_and_prices():
    assert not validate_candle(_good(high=90.0)).ok  # high < close
    assert not validate_candle(_good(low=120.0)).ok  # low > open
    assert not validate_candle(_good(close=-1.0)).ok  # non-positive
    assert not validate_candle(_good(interval=0)).ok  # bad interval


class _FakePublisher:
    def __init__(self):
        self.published = []
        self.dlq = []

    def publish(self, candle):
        self.published.append(candle)

    def publish_dlq(self, raw, reason):
        self.dlq.append((raw, reason))

    def flush(self):
        pass


class _FakeWS:
    """Minimal async context manager + async iterator mimicking a Kraken WS."""

    def __init__(self, messages):
        self._messages = messages

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def send(self, _):
        return None

    def __aiter__(self):
        async def gen():
            for m in self._messages:
                yield json.dumps(m)

        return gen()


def _ohlc_msg(row):
    return {"channel": "ohlc", "type": "update", "data": [row]}


def _ws_row(begin: str, **over):
    row = {
        "symbol": "BTC/USD",
        "interval": 1,
        "interval_begin": begin,  # ISO string, as Kraken v2 sends
        "open": "100.0",
        "high": "110.0",
        "low": "95.0",
        "close": "105.0",
        "vwap": "104.0",
        "volume": "2.0",
        "trades": 4,
    }
    row.update(over)
    return row


def test_run_emits_on_rollover_and_routes_bad_to_dlq():
    # Same series; a candle is emitted only when a LATER interval_begin arrives.
    messages = [
        _ohlc_msg(_ws_row("2026-07-17T15:45:00.000000000Z")),  # A (valid)
        _ohlc_msg(
            _ws_row("2026-07-17T15:46:00.000000000Z", high="90.0")
        ),  # rolls over A -> publish A; store bad B
        _ohlc_msg(
            _ws_row("2026-07-17T15:47:00.000000000Z")
        ),  # rolls over B -> B invalid -> DLQ; store C
    ]

    pub = _FakePublisher()
    asyncio.run(run(publisher=pub, ws_connect=lambda: _FakeWS(messages)))

    # A published (valid), B to DLQ (bad OHLC), C still in-progress (not emitted).
    assert len(pub.published) == 1
    assert pub.published[0]["close"] == 105.0
    assert pub.published[0]["open_time"] == 1_784_303_100  # 2026-07-17T15:45:00Z
    assert len(pub.dlq) == 1
    assert "OHLC" in pub.dlq[0][1] or "ordering" in pub.dlq[0][1]


def test_run_forever_reconnects_after_stream_error():
    """A dropped WebSocket must not kill the producer — it should reconnect.

    Kraken closes long-lived connections, so this guards the supervisor loop.
    """
    attempts = {"n": 0}

    def flaky_connect():
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise ConnectionError("no close frame received or sent")
        return _FakeWS(
            [
                _ohlc_msg(_ws_row("2026-07-17T15:45:00.000000000Z")),
                _ohlc_msg(_ws_row("2026-07-17T15:46:00.000000000Z")),
            ]
        )

    pub = _FakePublisher()
    asyncio.run(run_forever(publisher=pub, ws_connect=flaky_connect, max_backoff=0, max_restarts=2))

    # Reconnected after the failure and still published the rolled-over candle.
    assert attempts["n"] == 2
    assert len(pub.published) == 1
