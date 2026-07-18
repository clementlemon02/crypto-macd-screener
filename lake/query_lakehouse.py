"""Query the Iceberg lakehouse with DuckDB — the interactive/analytical reader.

This is DuckDB's role in the engine split: fast, single-node, zero-cluster reads
over the same Iceberg tables Spark writes. Spark is the writer and the
distributed-batch engine; DuckDB is what you reach for to poke at the lake.

Table locations are resolved from the **Nessie catalog** (not hardcoded), because
Nessie stores each table under a UUID-suffixed prefix and the current metadata
pointer moves with every commit.

Usage:
    python -m lake.query_lakehouse                       # medallion summary
    python -m lake.query_lakehouse --table gold.signals \
        --sql "select signal_type, count(*) n from tbl group by 1 order by 2 desc"
"""

from __future__ import annotations

import argparse
import os

import duckdb
import httpx

NESSIE_URI = os.environ.get("NESSIE_URI", "http://localhost:19120/api/v2")
NESSIE_REF = os.environ.get("NESSIE_REF", "main")


def metadata_location(table: str) -> str:
    """Resolve an Iceberg table's current metadata JSON via the Nessie catalog."""
    resp = httpx.get(f"{NESSIE_URI}/trees/{NESSIE_REF}/contents/{table}", timeout=15)
    resp.raise_for_status()
    payload = resp.json()
    content = payload.get("content", payload)
    loc = content.get("metadataLocation")
    if not loc:
        raise RuntimeError(f"no metadataLocation for {table!r}: {payload}")
    return loc


def connect() -> duckdb.DuckDBPyConnection:
    """DuckDB with the iceberg + httpfs extensions and MinIO S3 credentials."""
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


def main() -> None:
    ap = argparse.ArgumentParser(description="Query the Iceberg lakehouse with DuckDB")
    ap.add_argument("--table", help="Iceberg table, e.g. gold.signals")
    ap.add_argument("--sql", help="SQL over the alias `tbl`")
    args = ap.parse_args()

    con = connect()

    if args.table:
        scan = f"iceberg_scan('{metadata_location(args.table)}')"
        sql = (args.sql or "select * from tbl limit 20").replace("tbl", scan)
        cur = con.execute(sql)
        cols = [d[0] for d in cur.description]
        print("  " + " | ".join(cols))
        for row in cur.fetchall():
            print("  " + " | ".join(str(v) for v in row))
        return

    # Default: a medallion summary across all three layers. GOLD is dbt-owned, so
    # the table names carry dbt's model names (gold_signals, gold_screener_latest).
    for table in (
        "bronze.candles",
        "silver.candles_macd",
        "gold.gold_signals",
        "gold.gold_screener_latest",
    ):
        try:
            scan = f"iceberg_scan('{metadata_location(table)}')"
            n = con.execute(f"select count(*) from {scan}").fetchone()[0]
            print(f"  {table:<26} {n:>8} rows")
        except Exception as exc:  # noqa: BLE001 - report and continue
            print(f"  {table:<26} unavailable: {type(exc).__name__}")


if __name__ == "__main__":
    main()
