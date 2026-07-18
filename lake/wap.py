"""Write-Audit-Publish on a Nessie branch.

The problem WAP solves: a normal ETL run writes straight to `main`, so if the
transform produces bad data, consumers see it before anyone notices. With Nessie
the write lands on an isolated **branch**, gets **audited** there, and is only
**merged to main** (published) if the audit passes — otherwise the branch is
dropped and `main` never saw it. Readers on `main` are unaffected throughout.

    CREATE BRANCH etl_<ts> FROM main   ->  write SILVER on the branch
                                       ->  audit the branch
                     pass -> MERGE BRANCH INTO main      (publish)
                     fail -> DROP BRANCH                 (discard, main untouched)

Run (needs nessie-spark-extensions for the branch DDL):
    spark-submit ... --packages ...,org.projectnessie.nessie-integrations:\
nessie-spark-extensions-3.5_2.12:0.77.1 /app/lake/wap.py
"""

from __future__ import annotations

import argparse
import sys
import time

CATALOG = "lake"


def audit(spark, branch: str) -> list[str]:
    """Run data-quality checks against the branch. Returns a list of failures."""
    failures: list[str] = []
    table = f"{CATALOG}.silver.candles_macd"

    n = spark.sql(f"select count(*) as n from {table}").collect()[0]["n"]
    if n == 0:
        failures.append("SILVER is empty")

    nulls = spark.sql(
        f"select count(*) as n from {table} where symbol is null or open_time is null"
    ).collect()[0]["n"]
    if nulls:
        failures.append(f"{nulls} rows with null symbol/open_time")

    dupes = spark.sql(f"""
        select count(*) as n from (
            select symbol, interval, open_time, count(*) c
            from {table} group by 1,2,3 having count(*) > 1
        ) d
    """).collect()[0]["n"]
    if dupes:
        failures.append(f"{dupes} duplicated (symbol, interval, open_time) grains")

    print(f"  audit on {branch}: {n} SILVER rows, {len(failures)} failure(s)")
    return failures


def main() -> None:
    ap = argparse.ArgumentParser(description="Nessie write-audit-publish")
    ap.add_argument("--branch", default=f"etl_{int(time.time())}")
    ap.add_argument(
        "--fail-audit",
        action="store_true",
        help="inject a failure to prove main is protected (branch is dropped, not merged)",
    )
    args = ap.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("macd-wap").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    branch = args.branch
    main_before = spark.sql(f"select count(*) as n from {CATALOG}.silver.candles_macd").collect()[
        0
    ]["n"]
    print(f"main SILVER before: {main_before} rows")

    # --- WRITE: isolate the run on its own branch -------------------------
    spark.sql(f"CREATE BRANCH IF NOT EXISTS {branch} IN {CATALOG} FROM main")
    spark.sql(f"USE REFERENCE {branch} IN {CATALOG}")
    print(f"created + switched to branch {branch}")

    from build_medallion import build_silver  # rebuild SILVER from BRONZE on the branch

    n_silver = build_silver(spark)
    print(f"  wrote {n_silver} SILVER rows on {branch}")

    # --- AUDIT: validate on the branch, main still untouched --------------
    failures = audit(spark, branch)
    if args.fail_audit:
        failures.append("injected failure (--fail-audit)")

    # --- PUBLISH (or discard) --------------------------------------------
    if failures:
        for f in failures:
            print(f"  AUDIT FAILED: {f}")
        spark.sql(f"USE REFERENCE main IN {CATALOG}")
        spark.sql(f"DROP BRANCH {branch} IN {CATALOG}")
        after = spark.sql(f"select count(*) as n from {CATALOG}.silver.candles_macd").collect()[0][
            "n"
        ]
        print(f"discarded branch {branch}; main SILVER unchanged: {after} rows")
        sys.exit(1)

    spark.sql(f"USE REFERENCE main IN {CATALOG}")
    spark.sql(f"MERGE BRANCH {branch} INTO main IN {CATALOG}")
    spark.sql(f"DROP BRANCH {branch} IN {CATALOG}")  # merged; don't accumulate refs
    after = spark.sql(f"select count(*) as n from {CATALOG}.silver.candles_macd").collect()[0]["n"]
    print(f"published {branch} -> main (branch dropped); main SILVER now: {after} rows")


if __name__ == "__main__":
    main()
