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
        (the stream also upserts its hot window straight into Timescale)
                                                                              │
        DuckDB (interactive/backtest reads on Iceberg)          Streamlit dashboard
```

## Why these choices

| Decision | Reason |
|---|---|
| **One MACD kernel** (`src/macd_screener/core.py`) | Batch (Polars) and stream (Spark) call the *same* code → no train/serve skew. A unit test asserts they agree bit-for-bit. |
| **Recursive math in code, detection in SQL** | EMA is recursive (awkward/incorrect as a window function) so it lives in the engines; crossover detection is set-based, so it lives in dbt via `LAG()`. All four implementations (Python kernel, Polars, dbt, Spark) agree on **376** signals. |
| **Two-tier storage** | Iceberg lakehouse = cheap infinite history + backtesting; Timescale = low-latency serving. Decoupled access patterns. |
| **EMA state seeded from backfill** | `SEED_SOURCE` folds REST history through the kernel and broadcasts it, so the stream's first live candle emits a real MACD instead of ~34 NULLs — verified to match a batch run exactly (max Δ = 0). Without a seed, MACD stays NULL until warm, so a signal can never fire on a cold EMA. |
| **Redpanda over Kafka** | Kafka API, single binary, no ZooKeeper — right weight for a one-command local stack. Code is unchanged against real Kafka. |

## Conscious non-goals

Deliberately **not** included, to keep scope honest: Kubernetes (docker-compose fits a
single-node showcase), a cloud warehouse (redundant with the lakehouse), a data catalog
like DataHub (heavy for the payoff), and a second orchestrator/stream engine.

## Quickstart

```bash
make setup           # venv + deps
make test            # 19 unit tests, no infra needed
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
| `lake/build_medallion.py` | BRONZE→SILVER in Iceberg (idempotent `MERGE INTO`); dbt builds GOLD |
| `lake/spark_backtest.py` | distributed signal backtest → forward returns + win-rate |
| `lake/query_lakehouse.py` | DuckDB reader over Iceberg (locations resolved via Nessie) |
| `lake/maintenance.py` | Iceberg snapshot expiry / orphan cleanup (Nessie-aware) |
| `lake/wap.py` | Write-Audit-Publish on a Nessie branch (audit gate before merge) |
| `dbt/models/{silver,gold}/` | SILVER clean/dedup, GOLD signals (`LAG`) + screener mart |
| `serving/{publish_to_timescale,streamlit_app}.py` | Publish marts; dashboard |
| `orchestration/definitions.py` | Dagster assets, EOD schedule, stream-freshness sensor |
| `monitoring/`, `infra/terraform/`, `.github/workflows/` | Prometheus/Grafana, IaC skeleton, CI |

## Testing

`make test` runs 19 tests with no infrastructure. Highlights: batch↔stream consistency,
EMA state round-trip, producer reconnect, streaming contract-validation/DLQ routing, and
Polars↔SQL signal parity. CI (`.github/workflows/ci.yml`) also runs ruff and a hermetic `dbt build`.

## Lakehouse medallion

`make medallion` builds the full medallion in Iceberg on MinIO, catalogued by Nessie:

| Layer | Table | Built by | Contents |
|---|---|---|---|
| BRONZE | `lake.bronze.candles` | Spark | raw OHLCV, append-only/immutable |
| SILVER | `lake.silver.candles_macd` | Spark | deduped candles + EMA/MACD/histogram |
| GOLD | `lake.gold.gold_signals`, `lake.gold.gold_screener_latest` | **dbt** | signal events + screener mart |

The split is decision #3 made literal: **Spark** owns BRONZE/SILVER because the recursive
EMA needs the Python kernel, and **dbt** owns GOLD because crossover detection is set-based
SQL. `make medallion` builds the first two; `make dbt-lake` builds GOLD as Iceberg tables
through the Spark Thrift server (`make thrift` + `make thrift-init` once), running the same
16 model+test checks as the local target.

Two properties are verified, not just claimed:

* **Idempotent** — BRONZE merges insert-only on `(symbol, interval, open_time)`, SILVER
  merges upsert (Iceberg `MERGE INTO`). Re-running `make medallion` leaves row counts
  identical (3605 BRONZE / 3605 SILVER).
* **Consistent** — the lake's GOLD detects **376** signals, the same number as dbt, the
  Python kernel and the Spark backtest. Four independent implementations agree.

`make lakehouse` reads those Iceberg tables with **DuckDB** (its role in the engine split:
fast single-node analytics; Spark is the writer). Table locations are resolved from Nessie,
whose catalog is RocksDB-backed so it survives restarts.

**Write-Audit-Publish** (`make wap`): rebuilds SILVER on an isolated Nessie **branch**,
audits it there (row count, null keys, grain uniqueness), and only then `MERGE BRANCH ... INTO
main`. If the audit fails the branch is dropped and `main` never saw the bad data — verified
both ways (`make wap FAIL=1` leaves `main` unchanged). This is the payoff for choosing Nessie
over a plain catalog.

**Maintenance**: `make maintain` reports snapshot counts and runs Iceberg's expiry where it is
allowed. Under Nessie, Iceberg-native GC is *disabled by design* — a snapshot unreferenced on
`main` may still be live on another branch — so reclamation is `make gc`, which runs the
**ref-aware Nessie GC** (identify-live across every ref, then sweep). Verified: it deleted 39
unreferenced files (206→167 objects) with the medallion and dbt tests still passing afterwards.

## Signal backtest

`make backtest` runs the distributed Spark job (`lake/spark_backtest.py`) over the full
SILVER history: it re-detects signals with the *same* semantics as dbt and the Python
kernel (verified — all three agree on **376** signals), joins each to its forward returns
at 1/5/10/20 candles, and aggregates win-rate per (symbol, signal type, horizon).

Honest result: win rates land around **0.42–0.60** — MACD on daily crypto candles is close
to a coin flip. The per-signal outcome rows double as **labels** for the ML extension below.

## Roadmap

and an ML
feature-store extension (point-in-time-correct training sets from Iceberg time-travel — the
architecture and the backtest labels are already in place).
