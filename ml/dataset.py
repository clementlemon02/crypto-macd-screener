"""Build a reproducible, point-in-time-correct training set from the lakehouse.

Reproducibility here is deliberately belt-and-braces, because Iceberg time-travel
alone is **not** durable: after ``make gc`` reclaimed unreferenced files, the oldest
snapshot of ``lake.silver.candles_macd`` became unreadable (S3 NoSuchKey). A dataset
pinned only to a snapshot id can therefore rot silently.

So every export does two things:

1. **Creates a Nessie tag** at the current ``main`` commit. ``nessie-gc`` is
   ref-aware, so a tag keeps that commit's content live — the tagged data is
   protected from reclamation, and re-reading the tag later returns the same rows.
2. **Writes immutable Parquet + a manifest** containing the tag, the resolved
   Iceberg metadata locations, the feature list and a sha256 of the data — so the
   dataset is verifiable even independently of the lake.

The split is **time-based**: train on the older portion, test on the newer. Random
splits leak future information into training for time series and are the single
easiest way to get a dishonestly good score.

Usage:
    python -m ml.dataset --horizon 5 --test-frac 0.2
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import httpx

NESSIE_URI = os.environ.get("NESSIE_URI", "http://localhost:19120/api/v2")
OUT_ROOT = Path(os.environ.get("ML_DATA_ROOT", "data/ml"))

# Feature columns fed to the model. `close` is deliberately excluded: it is a raw
# price level, so including it would let the model key on symbol identity.
FEATURE_COLUMNS = [
    "macd_norm",
    "signal_norm",
    "hist_norm",
    "macd_minus_signal_norm",
    "return_1",
    "return_5",
    "return_10",
    "hist_slope",
    "volatility_10",
    "dist_from_high_20",
    "volume_z_20",
    "candles_since_signal",
]


def create_tag(name: str) -> dict:
    """Tag the current main commit so GC cannot reclaim this dataset's files.

    Idempotent: re-exporting an existing tag reuses it, which is what makes
    "same tag -> byte-identical dataset" verifiable.
    """
    existing = httpx.get(f"{NESSIE_URI}/trees/{name}", timeout=15)
    if existing.status_code == 200:
        return existing.json()["reference"]

    main = httpx.get(f"{NESSIE_URI}/trees/main", timeout=15).json()["reference"]
    resp = httpx.post(
        f"{NESSIE_URI}/trees", params={"name": name, "type": "TAG"}, json=main, timeout=15
    )
    resp.raise_for_status()
    return resp.json()["reference"]


def metadata_location(table: str, ref: str) -> str:
    """Resolve an Iceberg table's metadata JSON at a given Nessie ref."""
    resp = httpx.get(f"{NESSIE_URI}/trees/{ref}/contents/{table}", timeout=15)
    resp.raise_for_status()
    content = resp.json().get("content", {})
    loc = content.get("metadataLocation")
    if not loc:
        raise RuntimeError(f"no metadataLocation for {table} at ref {ref}")
    return loc


def _duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs; INSTALL iceberg; LOAD iceberg;")
    con.execute(f"""
        SET s3_endpoint='{os.environ.get("S3_ENDPOINT", "localhost:9000")}';
        SET s3_access_key_id='{os.environ.get("AWS_ACCESS_KEY_ID", "minio")}';
        SET s3_secret_access_key='{os.environ.get("AWS_SECRET_ACCESS_KEY", "minio12345")}';
        SET s3_url_style='path';
        SET s3_use_ssl=false;
    """)
    return con


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> None:
    ap = argparse.ArgumentParser(description="Export a point-in-time ML training set")
    ap.add_argument("--horizon", type=int, default=5, help="label horizon in candles")
    ap.add_argument("--test-frac", type=float, default=0.2, help="newest fraction held out")
    ap.add_argument("--tag", default=None, help="Nessie tag name (default: train_<utc>)")
    args = ap.parse_args()

    tag_name = args.tag or f"train_{datetime.now(UTC):%Y%m%dT%H%M%S}"
    tag = create_tag(tag_name)
    print(f"created Nessie tag {tag['name']} @ {tag['hash'][:12]} (protects this data from GC)")

    feat_loc = metadata_location("gold.gold_ml_features", tag_name)
    label_loc = metadata_location("gold.gold_ml_labels", tag_name)

    con = _duckdb()
    cols = ", ".join(f"f.{c}" for c in FEATURE_COLUMNS)
    con.execute(f"""
        create temp table joined as
        select f.symbol, f.interval, f.open_time, {cols},
               l.forward_return, l.label_up
        from iceberg_scan('{feat_loc}') f
        join iceberg_scan('{label_loc}') l
          on f.symbol = l.symbol and f.interval = l.interval and f.open_time = l.open_time
        where l.horizon = {args.horizon}
          and {" and ".join(f"f.{c} is not null" for c in FEATURE_COLUMNS)}
        order by f.open_time, f.symbol
    """)

    n = con.execute("select count(*) from joined").fetchone()[0]
    if n == 0:
        raise SystemExit("no rows — build gold_ml_features / gold_ml_labels first")

    # Time-based split: every training row is strictly older than every test row.
    cutoff = con.execute(
        f"select quantile_cont(open_time, {1 - args.test_frac}) from joined"
    ).fetchone()[0]

    out_dir = OUT_ROOT / tag_name
    out_dir.mkdir(parents=True, exist_ok=True)
    con.execute(
        f"copy (select * from joined where open_time <= {cutoff}) "
        f"to '{out_dir / 'train.parquet'}' (format parquet)"
    )
    con.execute(
        f"copy (select * from joined where open_time > {cutoff}) "
        f"to '{out_dir / 'test.parquet'}' (format parquet)"
    )
    n_train = con.execute(f"select count(*) from joined where open_time <= {cutoff}").fetchone()[0]
    n_test = con.execute(f"select count(*) from joined where open_time > {cutoff}").fetchone()[0]

    manifest = {
        "nessie_tag": tag["name"],
        "nessie_hash": tag["hash"],
        "features_metadata_location": feat_loc,
        "labels_metadata_location": label_loc,
        "horizon": args.horizon,
        "feature_columns": FEATURE_COLUMNS,
        "split": {"cutoff_open_time": int(cutoff), "n_train": n_train, "n_test": n_test},
        "sha256": {
            "train.parquet": _sha256(out_dir / "train.parquet"),
            "test.parquet": _sha256(out_dir / "test.parquet"),
        },
        "created_utc": datetime.now(UTC).isoformat(),
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2))

    print(f"rows={n}  train={n_train}  test={n_test}  (cutoff open_time={int(cutoff)})")
    print(f"wrote {out_dir}/  sha256(train)={manifest['sha256']['train.parquet'][:16]}...")


if __name__ == "__main__":
    main()
