"""Kraken public market-data client (REST) + shared candle model.

Only the *public* OHLC endpoint is used — no auth, no keys, US-accessible. This
feeds two things: the historical **backfill** (seeding EMA warm-up before the
stream trusts its state) and the **EOD** daily pull.

Docs: https://docs.kraken.com/api/docs/rest-api/get-ohlc-data
Response shape:
    { "error": [...],
      "result": { "<PAIR>": [[time, open, high, low, close, vwap, volume, count], ...],
                  "last": <cursor> } }
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

import httpx
from tenacity import retry, stop_after_attempt, wait_exponential

KRAKEN_REST = "https://api.kraken.com/0/public"


@dataclass(frozen=True)
class Candle:
    """One OHLCV candle. This is the canonical row shape landed in BRONZE and the
    same shape the WebSocket producer emits, so batch and stream converge."""

    symbol: str  # canonical "BTC/USD"
    interval: int  # minutes (matches Kraken OHLC interval)
    open_time: int  # unix seconds, candle start — natural key with (symbol, interval)
    open: float
    high: float
    low: float
    close: float
    vwap: float
    volume: float
    count: int
    source: str = "kraken-rest"

    def as_dict(self) -> dict:
        return asdict(self)


def _parse_row(symbol: str, interval: int, row: list, source: str) -> Candle:
    # Kraken returns numbers as strings; coerce explicitly.
    return Candle(
        symbol=symbol,
        interval=interval,
        open_time=int(row[0]),
        open=float(row[1]),
        high=float(row[2]),
        low=float(row[3]),
        close=float(row[4]),
        vwap=float(row[5]),
        volume=float(row[6]),
        count=int(row[7]),
        source=source,
    )


@retry(stop=stop_after_attempt(4), wait=wait_exponential(multiplier=1, max=20), reraise=True)
def fetch_ohlc(
    rest_pair: str,
    interval: int,
    symbol: str | None = None,
    since: int | None = None,
    client: httpx.Client | None = None,
) -> list[Candle]:
    """Fetch OHLC candles for one pair/interval.

    ``since`` is a unix-seconds cursor (exclusive-ish per Kraken semantics).
    Retries with exponential backoff on transient network/HTTP errors. Kraken
    caps the response at ~720 candles, so callers paginate using ``since``.
    """
    params: dict[str, object] = {"pair": rest_pair, "interval": interval}
    if since is not None:
        params["since"] = since

    owns_client = client is None
    client = client or httpx.Client(timeout=30.0)
    try:
        resp = client.get(f"{KRAKEN_REST}/OHLC", params=params)
        resp.raise_for_status()
        payload = resp.json()
    finally:
        if owns_client:
            client.close()

    if payload.get("error"):
        raise RuntimeError(f"Kraken API error for {rest_pair}: {payload['error']}")

    result = payload["result"]
    # The result key is the canonical pair name Kraken chooses, not necessarily
    # our altname — grab the one non-"last" key.
    data_key = next(k for k in result if k != "last")
    rows = result[data_key]
    canonical = symbol or rest_pair
    return [_parse_row(canonical, interval, r, "kraken-rest") for r in rows]
