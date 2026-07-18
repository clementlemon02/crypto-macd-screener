"""Train a direction classifier on the point-in-time dataset, tracked in MLflow.

The goal of this script is an *honest* evaluation, not a good-looking number. The
backtest already established that MACD signals on daily crypto are close to a coin
flip, so the expected outcome is "no meaningful edge" — and the script is built to
say so plainly rather than hide it:

* every model is compared against a **majority-class baseline**; beating 50% means
  nothing if the classes are 52/48;
* validation is **walk-forward** (``TimeSeriesSplit``) — never shuffled, because a
  random split lets the model train on the future of its own test set;
* the held-out test set is strictly newer than all training data;
* the MLflow run records the **Nessie tag, metadata locations and dataset sha256**,
  so any reported metric can be traced back to the exact bytes it came from.

Usage:
    python -m ml.train --dataset data/ml/<tag>
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import mlflow
import mlflow.sklearn
import pandas as pd
from sklearn.dummy import DummyClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, precision_score, recall_score, roc_auc_score
from sklearn.model_selection import TimeSeriesSplit, cross_val_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler


def evaluate(name: str, model, x_test, y_test) -> dict:
    pred = model.predict(x_test)
    metrics = {
        f"{name}_accuracy": accuracy_score(y_test, pred),
        f"{name}_precision": precision_score(y_test, pred, zero_division=0),
        f"{name}_recall": recall_score(y_test, pred, zero_division=0),
    }
    if hasattr(model, "predict_proba"):
        proba = model.predict_proba(x_test)[:, 1]
        # AUC is undefined if the test set is single-class.
        if len(set(y_test)) > 1:
            metrics[f"{name}_roc_auc"] = roc_auc_score(y_test, proba)
    return metrics


def main() -> None:
    ap = argparse.ArgumentParser(description="Train the MACD direction classifier")
    ap.add_argument("--dataset", required=True, help="directory produced by ml.dataset")
    ap.add_argument("--experiment", default="macd-direction")
    ap.add_argument(
        "--tracking-uri",
        default="sqlite:///mlflow.db",
        help="MLflow backend; sqlite keeps tracking local with no extra container "
        "(the file store is deprecated and refuses to start)",
    )
    args = ap.parse_args()

    ds = Path(args.dataset)
    manifest = json.loads((ds / "manifest.json").read_text())
    features = manifest["feature_columns"]

    train = pd.read_parquet(ds / "train.parquet")
    test = pd.read_parquet(ds / "test.parquet")

    # Guard the split invariant here too, not just in tests: a leaky dataset must
    # never reach training silently.
    if train["open_time"].max() >= test["open_time"].min():
        raise SystemExit("train/test overlap in time — refusing to train on leaked data")

    x_train, y_train = train[features], train["label_up"]
    x_test, y_test = test[features], test["label_up"]

    mlflow.set_tracking_uri(args.tracking_uri)
    mlflow.set_experiment(args.experiment)

    with mlflow.start_run():
        # Provenance: metrics are meaningless without the exact data they came from.
        mlflow.log_params(
            {
                "nessie_tag": manifest["nessie_tag"],
                "nessie_hash": manifest["nessie_hash"][:16],
                "horizon": manifest["horizon"],
                "n_train": len(train),
                "n_test": len(test),
                "n_features": len(features),
                "model": "LogisticRegression",
            }
        )
        mlflow.set_tags(
            {
                "dataset_sha256_train": manifest["sha256"]["train.parquet"],
                "features_metadata_location": manifest["features_metadata_location"],
                "split": "time-based (train strictly older than test)",
            }
        )

        baseline = DummyClassifier(strategy="most_frequent").fit(x_train, y_train)
        model = Pipeline(
            [("scale", StandardScaler()), ("clf", LogisticRegression(max_iter=1000))]
        ).fit(x_train, y_train)

        # Walk-forward CV on the training portion only.
        cv = TimeSeriesSplit(n_splits=5)
        cv_scores = cross_val_score(model, x_train, y_train, cv=cv, scoring="roc_auc")

        metrics = {
            **evaluate("baseline", baseline, x_test, y_test),
            **evaluate("model", model, x_test, y_test),
            "cv_roc_auc_mean": float(cv_scores.mean()),
            "cv_roc_auc_std": float(cv_scores.std()),
            "test_positive_rate": float(y_test.mean()),
        }
        mlflow.log_metrics(metrics)
        mlflow.sklearn.log_model(model, name="model")

        base_acc = metrics["baseline_accuracy"]
        model_acc = metrics["model_accuracy"]
        auc = metrics.get("model_roc_auc", float("nan"))
        lift = model_acc - base_acc

        print(f"\ndataset      : {manifest['nessie_tag']} (horizon {manifest['horizon']})")
        print(f"train / test : {len(train)} / {len(test)}")
        print(f"baseline acc : {base_acc:.4f}  (always predict the majority class)")
        print(f"model acc    : {model_acc:.4f}   lift {lift:+.4f}")
        print(f"model ROC-AUC: {auc:.4f}")
        print(f"walk-fwd CV  : {cv_scores.mean():.4f} +/- {cv_scores.std():.4f} ROC-AUC")

        # The honest verdict. 0.5 AUC is a coin flip; CV noise sets the bar for
        # whether any apparent edge is real.
        if auc == auc and auc > 0.5 + 2 * cv_scores.std() and lift > 0:
            verdict = "possible weak edge — would need more data//walk-forward trading test"
        else:
            verdict = (
                "NO meaningful edge over the baseline — consistent with the backtest's "
                "coin-flip win rates. This is the expected, honest result."
            )
        print(f"verdict      : {verdict}\n")
        mlflow.set_tag("verdict", verdict)


if __name__ == "__main__":
    main()
