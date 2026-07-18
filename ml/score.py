"""Batch-score the latest candles and publish model confidence to Timescale.

Closes the ML loop: the dashboard shows the model's probability beside the
rule-based MACD signal, so the heuristic and the model can be compared directly.

Two properties carried over from the rest of the pipeline:

* **Train/serve consistency** — scoring reads the *same* ``gold_ml_features``
  table the training set was built from, so there is no second feature
  implementation that could drift from the first.
* **Idempotent publish** — upsert on ``(symbol, interval, open_time, horizon)``,
  the same pattern as ``serving/publish_to_timescale.py``.

Usage:
    python -m ml.score --experiment macd-direction --horizon 5
"""

from __future__ import annotations

import argparse
import os

import mlflow
import psycopg

from ml.dataset import FEATURE_COLUMNS, _duckdb, metadata_location


def latest_model(tracking_uri: str, experiment: str):
    """Load the most recent model logged to the experiment, with its run id."""
    mlflow.set_tracking_uri(tracking_uri)
    client = mlflow.MlflowClient()
    exp = client.get_experiment_by_name(experiment)
    if exp is None:
        raise SystemExit(f"no MLflow experiment named {experiment!r} — run ml.train first")
    runs = client.search_runs(
        [exp.experiment_id], order_by=["attributes.start_time DESC"], max_results=1
    )
    if not runs:
        raise SystemExit(f"experiment {experiment!r} has no runs")
    run_id = runs[0].info.run_id
    return mlflow.sklearn.load_model(f"runs:/{run_id}/model"), run_id


def main() -> None:
    ap = argparse.ArgumentParser(description="Score latest candles, publish to Timescale")
    ap.add_argument("--experiment", default="macd-direction")
    ap.add_argument("--tracking-uri", default="sqlite:///mlflow.db")
    ap.add_argument("--horizon", type=int, default=5)
    ap.add_argument("--ref", default="main", help="Nessie ref to read features from")
    args = ap.parse_args()

    model, run_id = latest_model(args.tracking_uri, args.experiment)
    print(f"loaded model from MLflow run {run_id}")

    con = _duckdb()
    feat_loc = metadata_location("gold.gold_ml_features", args.ref)
    cols = ", ".join(FEATURE_COLUMNS)
    # Latest fully-populated feature row per series.
    rows = con.execute(f"""
        select symbol, interval, open_time, {cols} from (
            select *, row_number() over (
                partition by symbol, interval order by open_time desc) as rn
            from iceberg_scan('{feat_loc}')
            where {" and ".join(f"{c} is not null" for c in FEATURE_COLUMNS)}
        ) t where rn = 1
        order by symbol
    """).fetchdf()

    if rows.empty:
        raise SystemExit("no scoreable feature rows")

    proba = model.predict_proba(rows[FEATURE_COLUMNS])[:, 1]
    rows["proba_up"] = proba
    rows["predicted_up"] = proba >= 0.5

    dsn = os.environ.get(
        "TIMESCALE_DSN", "host=localhost port=5433 dbname=macd user=macd password=macd"
    )
    payload = [
        {
            "symbol": r.symbol,
            "interval": int(r.interval),
            "open_time": int(r.open_time),
            "horizon": args.horizon,
            "proba_up": float(r.proba_up),
            "predicted_up": bool(r.predicted_up),
            "model_version": run_id,
        }
        for r in rows.itertuples(index=False)
    ]
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO ml_predictions
              (symbol, interval, open_time, horizon, proba_up, predicted_up, model_version)
            VALUES (%(symbol)s, %(interval)s, %(open_time)s, %(horizon)s,
                    %(proba_up)s, %(predicted_up)s, %(model_version)s)
            ON CONFLICT (symbol, interval, open_time, horizon) DO UPDATE SET
              proba_up = EXCLUDED.proba_up,
              predicted_up = EXCLUDED.predicted_up,
              model_version = EXCLUDED.model_version,
              scored_at = now()
            """,
            payload,
        )
        conn.commit()

    print(f"scored + published {len(payload)} rows (horizon {args.horizon}):")
    for p in payload:
        print(f"  {p['symbol']:<9} P(up)={p['proba_up']:.3f}  predicted_up={p['predicted_up']}")


if __name__ == "__main__":
    main()
