"""Iceberg table maintenance: expire snapshots + remove orphan files.

Iceberg keeps every snapshot until told otherwise, and failed/aborted writes can
leave data files that no snapshot references. Without periodic maintenance a
lakehouse grows monotonically and metadata listing slows down — so this is a real
operational job, not a nicety. Run it on a schedule (a Dagster asset is the
natural home).

  * ``expire_snapshots``    — drops snapshots older than the retention window,
    keeping the last N so time-travel still works for recent history.
  * ``remove_orphan_files`` — deletes files under the table location that no
    snapshot references.

Two caveats that matter in this stack:

1. **Under Nessie, Iceberg-native GC is disabled on purpose.** Nessie sets
   ``gc.enabled=false`` because a snapshot that looks unreferenced on ``main``
   may still be referenced by another branch or tag — letting Iceberg delete its
   files would corrupt those refs. Expiry there is the job of **Nessie GC**,
   wired up as ``make gc`` — it walks every ref, marks live content, then sweeps
   unreferenced files (verified: reclaimed 39 files with the medallion intact).
   This script detects that case and says so instead of failing noisily; it still
   works normally against catalogs where GC is enabled (Hadoop/REST/Glue).
2. ``remove_orphan_files`` only cleans *within a live table's* location. Data for
   **dropped** tables is not reclaimed unless the drop was a PURGE — those
   prefixes must be removed from object storage separately.

Run:
    spark-submit ... /app/lake/maintenance.py --retain-last 3 --older-than-days 7
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime, timedelta

CATALOG = "lake"
TABLES = (
    "bronze.candles",
    "silver.candles_macd",
    "gold.gold_signals",
    "gold.gold_screener_latest",
)


def main() -> None:
    ap = argparse.ArgumentParser(description="Iceberg maintenance")
    ap.add_argument("--retain-last", type=int, default=3, help="snapshots to keep per table")
    ap.add_argument(
        "--older-than-days",
        type=float,
        default=7.0,
        help="expire snapshots / orphans older than this many days",
    )
    ap.add_argument("--tables", default=",".join(TABLES))
    args = ap.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("macd-iceberg-maintenance").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    cutoff = datetime.now(UTC) - timedelta(days=args.older_than_days)
    cutoff_sql = cutoff.strftime("%Y-%m-%d %H:%M:%S")

    gc_disabled = False
    for table in [t.strip() for t in args.tables.split(",") if t.strip()]:
        fq = f"{CATALOG}.{table}"
        try:
            before = spark.sql(f"select count(*) as n from {fq}.snapshots").collect()[0]["n"]
            spark.sql(
                f"CALL {CATALOG}.system.expire_snapshots("
                f"table => '{table}', older_than => TIMESTAMP '{cutoff_sql}', "
                f"retain_last => {args.retain_last})"
            )
            after = spark.sql(f"select count(*) as n from {fq}.snapshots").collect()[0]["n"]

            orphans = spark.sql(
                f"CALL {CATALOG}.system.remove_orphan_files("
                f"table => '{table}', older_than => TIMESTAMP '{cutoff_sql}')"
            ).count()
            print(f"  {table:<28} snapshots {before}->{after}, orphan files removed: {orphans}")
        except Exception as exc:  # noqa: BLE001 - report per-table and continue
            if "GC is disabled" in str(exc):
                gc_disabled = True
                snaps = spark.sql(f"select count(*) as n from {fq}.snapshots").collect()[0]["n"]
                print(
                    f"  {table:<28} {snaps} snapshots — GC delegated to Nessie (gc.enabled=false)"
                )
            else:
                print(f"  {table:<28} FAILED: {type(exc).__name__}: {exc}")

    if gc_disabled:
        print(
            "\nNessie catalog detected: Iceberg-native expiry is disabled by design, because a\n"
            "snapshot unreferenced on `main` may still be live on another branch/tag. Reclaim\n"
            "storage with the ref-aware Nessie GC instead:\n"
            "    make gc            # identify-live + sweep, deletes unreferenced files\n"
            "    make gc CUTOFF=5   # keep the last 5 commits live\n"
            "This job still performs real expiry against GC-enabled catalogs (Hadoop/REST/Glue)."
        )
    print("maintenance complete")


if __name__ == "__main__":
    main()
