"""Dagster definitions: the daily EOD refresh job + schedule, plus a sensor that
watches the streaming job's freshness.

The batch lineage is modelled as four assets that shell out to the same
entrypoints a human runs (backfill -> silver -> dbt -> publish), so orchestration
stays a thin, observable control plane over the real pipeline rather than a
reimplementation of it. Each asset sets its own subprocess env (PYTHONPATH, dbt
paths, Timescale DSN) so it runs correctly no matter how the daemon is launched.

Run the UI:      dagster dev -m orchestration.definitions
Run the job now: dagster asset materialize --select '*' -m orchestration.definitions
"""

# NOTE: no `from __future__ import annotations` here — Dagster resolves the
# `context` parameter's type at definition time, and stringized annotations break
# its asset validation.

import os
import subprocess
import time
from pathlib import Path

from dagster import (
    AssetExecutionContext,
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    RunRequest,
    ScheduleDefinition,
    SkipReason,
    asset,
    define_asset_job,
    sensor,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC = str(REPO_ROOT / "src")
DATA = REPO_ROOT / "data"
SILVER_PARQUET = str(DATA / "silver" / "candles_macd.parquet")
DUCKDB_PATH = str(DATA / "warehouse.duckdb")

# Timescale DSN (host port 5433 -> container 5432; see docker-compose).
TIMESCALE_DSN = os.environ.get(
    "TIMESCALE_DSN", "host=localhost port=5433 dbname=macd user=macd password=macd"
)


def _run(
    context: AssetExecutionContext,
    *cmd: str,
    cwd: Path | None = None,
    extra_env: dict | None = None,
) -> None:
    """Run a pipeline entrypoint as a subprocess, streaming output to the log.

    The child env always carries PYTHONPATH=src so the macd_screener package
    imports; callers add job-specific vars (dbt paths, DSN) via extra_env.
    """
    env = {**os.environ, "PYTHONPATH": SRC, **(extra_env or {})}
    context.log.info("exec: %s (cwd=%s)", " ".join(cmd), cwd or REPO_ROOT)
    proc = subprocess.run(
        cmd,
        cwd=str(cwd or REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    if proc.stdout:
        context.log.info(proc.stdout.strip())
    if proc.returncode != 0:
        stderr = (proc.stderr or "").strip()
        context.log.error(stderr)
        tail = "\n".join(stderr.splitlines()[-5:])
        raise RuntimeError(f"{cmd[0]} failed (code {proc.returncode}):\n{tail}")


@asset(group_name="batch")
def bronze_candles(context: AssetExecutionContext) -> None:
    """Kraken REST daily history -> BRONZE parquet (system of record)."""
    _run(
        context, "python", "-m", "ingestion.backfill", "--interval", "1440", "--out", "data/bronze"
    )


@asset(deps=[bronze_candles], group_name="batch")
def silver_macd(context: AssetExecutionContext) -> None:
    """Polars EOD MACD over BRONZE -> SILVER + GOLD parquet."""
    _run(context, "python", "-m", "batch.eod_polars", "--bronze", "data/bronze", "--out", "data")


@asset(deps=[silver_macd], group_name="batch")
def dbt_marts(context: AssetExecutionContext) -> None:
    """dbt build: GOLD signals + screener mart + data-quality tests (DuckDB)."""
    _run(
        context,
        "dbt",
        "build",
        cwd=REPO_ROOT / "dbt",
        extra_env={
            "DBT_PROFILES_DIR": ".",
            "SILVER_PARQUET": SILVER_PARQUET,
            "DBT_DUCKDB_PATH": DUCKDB_PATH,
        },
    )


@asset(deps=[dbt_marts], group_name="serving")
def timescale_publish(context: AssetExecutionContext) -> None:
    """Upsert GOLD marts -> Timescale serving tables (idempotent)."""
    _run(
        context,
        "python",
        "-m",
        "serving.publish_to_timescale",
        extra_env={"TIMESCALE_DSN": TIMESCALE_DSN, "DBT_DUCKDB_PATH": DUCKDB_PATH},
    )


@asset(deps=[dbt_marts], group_name="ml")
def ml_dataset(context: AssetExecutionContext) -> None:
    """Export a point-in-time training set, pinned to a fresh Nessie tag.

    The tag is what makes the dataset reproducible: nessie-gc is ref-aware, so a
    tagged commit's files survive reclamation.
    """
    _run(context, "python", "-m", "ml.dataset", "--horizon", "5")


@asset(deps=[ml_dataset], group_name="ml")
def ml_model(context: AssetExecutionContext) -> None:
    """Train the direction classifier and record the run in MLflow."""
    newest = sorted(Path("data/ml").glob("*/"), key=lambda p: p.stat().st_mtime)[-1]
    _run(context, "python", "-m", "ml.train", "--dataset", str(newest))


@asset(deps=[ml_model], group_name="serving")
def ml_predictions(context: AssetExecutionContext) -> None:
    """Score the latest candles and publish model confidence to Timescale."""
    _run(
        context,
        "python",
        "-m",
        "ml.score",
        "--horizon",
        "5",
        extra_env={"TIMESCALE_DSN": TIMESCALE_DSN},
    )


# The daily job: run the whole batch lineage end to end.
eod_job = define_asset_job("eod_refresh", selection=AssetSelection.all())

# Crypto daily candles close at 00:00 UTC; refresh at 00:15 UTC.
eod_schedule = ScheduleDefinition(
    job=eod_job,
    cron_schedule="15 0 * * *",
    name="daily_eod",
    default_status=DefaultScheduleStatus.RUNNING,
)


@sensor(job=eod_job, minimum_interval_seconds=60)
def stream_freshness_sensor(context):
    """Fallback safety net: if the Spark stream's freshness heartbeat goes stale
    (no new candle for STREAM_MAX_AGE_SECONDS), trigger a batch refresh so serving
    data does not go stale while the stream is down.

    The Spark job writes ``STREAM_HEARTBEAT_FILE`` with the newest candle's unix
    time each micro-batch; this reads it. Kept dependency-light so the daemon
    never blocks.
    """
    max_age = int(os.environ.get("STREAM_MAX_AGE_SECONDS", "900"))
    hb_file = os.environ.get("STREAM_HEARTBEAT_FILE", "/tmp/macd_stream_heartbeat")
    try:
        last_ts = int(Path(hb_file).read_text().strip())
    except (OSError, ValueError):
        return SkipReason("no stream heartbeat yet")

    age = time.time() - last_ts
    if age > max_age:
        return RunRequest(
            run_key=f"stale-{int(last_ts)}", tags={"reason": f"stream stale {int(age)}s"}
        )
    return SkipReason(f"stream fresh ({int(age)}s)")


defs = Definitions(
    assets=[
        bronze_candles,
        silver_macd,
        dbt_marts,
        timescale_publish,
        ml_dataset,
        ml_model,
        ml_predictions,
    ],
    jobs=[eod_job],
    schedules=[eod_schedule],
    sensors=[stream_freshness_sensor],
)
