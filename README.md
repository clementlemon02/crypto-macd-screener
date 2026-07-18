# Crypto MACD Signal Screener

A data-engineering project that computes the **MACD** indicator across a universe of
crypto pairs, detects signal events (bullish/bearish crossovers, zero-line crossings),
keeps full history in an **Iceberg lakehouse** for analytics/backtesting, and serves a
live screener from **TimescaleDB**. MACD runs on two cadences — **real-time intraday**
(Spark Structured Streaming) and **daily EOD** (Polars).

Data source: **Kraken's public API** — free, no auth, US-accessible. WebSocket for
live candles, REST for historical backfill.

```
Kraken WS ─▶ ws_producer ─▶ Redpanda ─▶ Spark Structured Streaming ─┬─▶ Iceberg BRONZE (MinIO)
(realtime)     (Avro +        (Kafka)     (stateful EMA per symbol)  └─▶ Timescale (hot upsert)
             Schema Registry,             via applyInPandasWithState
             DLQ for bad candles)
Kraken REST ─▶ backfill / eod (Polars) ────────────────────────────────▶ Iceberg BRONZE
                                                                              │
        dbt (BRONZE ─▶ SILVER dedup ─▶ GOLD signals via LAG ─▶ screener mart) │
                                                                              │
        Dagster (EOD schedule + stream-freshness sensor + publish asset) ─────▶ Timescale
                                                                              │
        DuckDB (interactive/backtest reads on Iceberg)          Streamlit dashboard
```

## Why these choices

| Decision | Reason |
|---|---|
| **One MACD kernel** (`src/macd_screener/core.py`) | Batch (Polars) and stream (Spark) call the *same* code → no train/serve skew. A unit test asserts they agree bit-for-bit. |
| **Recursive math in code, detection in SQL** | EMA is recursive (awkward/incorrect as a window function) so it lives in the engines; crossover detection is set-based, so it lives in dbt via `LAG()`. Both produce identical signals (verified: 381 = 381 on live data). |
| **Two-tier storage** | Iceberg lakehouse = cheap infinite history + backtesting; Timescale = low-latency serving. Decoupled access patterns. |
| **EMA state seeded from backfill** | Streaming EMA is warmed from REST history so signals never fire on a cold indicator. State is JSON-serialisable for Spark checkpointing (test: `test_incremental_state_roundtrip`). |
| **Redpanda over Kafka** | Kafka API, single binary, no ZooKeeper — right weight for a one-command local stack. Code is unchanged against real Kafka. |

## Conscious non-goals

Deliberately **not** included, to keep scope honest: Kubernetes (docker-compose fits a
single-node showcase), a cloud warehouse (redundant with the lakehouse), a data catalog
like DataHub (heavy for the payoff), and a second orchestrator/stream engine.

## Quickstart

```bash
make setup           # venv + deps
make test            # 16 unit tests, no infra needed
make eod             # fetch live daily candles -> SILVER/GOLD parquet
make dbt             # build dbt models + data-quality tests (duckdb)
make dashboard       # Streamlit screener over the parquet

# Full stack (needs Docker):
make up              # Redpanda, MinIO, Nessie, Spark, Timescale, Dagster, Streamlit, Prom/Grafana
make backfill        # seed BRONZE history
make stream          # launch the Spark streaming MACD job
```

## Layout

| Path | What |
|---|---|
| `src/macd_screener/core.py` | MACD kernel — batch + incremental APIs, signal detection |
| `src/macd_screener/{kraken,config,indicators}.py` | Kraken client, universe config, Polars transform |
| `ingestion/{backfill,ws_producer}.py` | REST backfill; WS→Redpanda producer (Avro, validation, DLQ) |
| `batch/eod_polars.py` | Polars EOD MACD → SILVER/GOLD |
| `streaming/spark_macd_stream.py` | Spark Structured Streaming stateful MACD |
| `dbt/models/{silver,gold}/` | SILVER clean/dedup, GOLD signals (`LAG`) + screener mart |
| `serving/{publish_to_timescale,streamlit_app}.py` | Publish marts; dashboard |
| `orchestration/definitions.py` | Dagster assets, EOD schedule, stream-freshness sensor |
| `monitoring/`, `infra/terraform/`, `.github/workflows/` | Prometheus/Grafana, IaC skeleton, CI |

## Testing

`make test` runs 16 tests with no infrastructure. Highlights: batch↔stream consistency,
EMA state round-trip, streaming contract-validation/DLQ routing, and Polars↔SQL signal
parity. CI (`.github/workflows/ci.yml`) also runs ruff and a hermetic `dbt build`.

## Roadmap

Backtesting at scale (Spark over full Iceberg history), signal-quality analytics,
Nessie write-audit-publish, and an ML feature-store extension (point-in-time-correct
training sets from Iceberg time-travel — the architecture is already set up for it).
