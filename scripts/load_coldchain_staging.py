#!/usr/bin/env python3
"""
load_staging_phase3.py  -  IoT CSV  ->  Postgres staging table

Loads 07_iot_streaming_data.csv into stg_iot.
Every column is loaded as TEXT (same pattern as Phase 1/2 load_staging.py).
Uses Postgres COPY for speed on the 293K-row baseline file.

Lineage columns _batch_id and _loaded_at are added so each micro-batch
can be traced.  Loading the same --batch-id twice is skipped (idempotent).

  python load_staging_phase3.py                                       # baseline (replace)
  python load_staging_phase3.py --mode append --batch-id refresh1 --data-dir ../data/refresh1
"""
import argparse
import csv
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import psycopg2

PG = dict(
    host=os.getenv("PGHOST", "localhost"),
    port=int(os.getenv("PGPORT", "5433")),
    user=os.getenv("PGUSER", "postgres"),
    password=os.getenv("PGPASSWORD", "postgres"),
    dbname=os.getenv("PGDATABASE", "postgres"),
)
SCHEMA = os.getenv("PG_SCHEMA", "public")
DATA_DIR = Path(os.getenv("DATA_DIR", Path(__file__).resolve().parent.parent / "data"))

FILE_SETS = {
    "iot": [
        ("07_iot_streaming_data.csv", os.getenv("STG_IOT", "stg_iot")),
    ],
}

METRICS_COLS = ["batch_id", "table_name", "source_file", "mode", "rows_loaded",
                "table_rows_after", "seconds", "loaded_at"]
METRICS_DDL = """CREATE TABLE IF NOT EXISTS load_metrics (
    batch_id TEXT, table_name TEXT, source_file TEXT, mode TEXT,
    rows_loaded BIGINT, table_rows_after BIGINT, seconds NUMERIC(10,2),
    loaded_at TIMESTAMP DEFAULT now())"""


def q(name):
    return '"' + name.replace('"', '""') + '"'


def ensure_metrics_table(cur):
    """Create load_metrics if missing or if its columns changed."""
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name='load_metrics' ORDER BY ordinal_position",
        (SCHEMA,),
    )
    have = [r[0] for r in cur.fetchall()]
    if have and have != METRICS_COLS:
        cur.execute("DROP TABLE load_metrics")
        have = []
    if not have:
        cur.execute(METRICS_DDL)


def load_one(cur, path, table, mode, batch_id):
    """Load one CSV into one staging table."""
    with open(path, encoding="utf-8-sig", newline="") as f:
        header = next(csv.reader(f))
    cols = [h.strip() for h in header]
    full = f"{q(SCHEMA)}.{q(table)}"

    # idempotent: skip if this batch was already loaded
    if mode == "append":
        cur.execute(
            "SELECT 1 FROM load_metrics WHERE batch_id=%s AND table_name=%s",
            (batch_id, table),
        )
        if cur.fetchone():
            print(f"{table}: batch '{batch_id}' already loaded, skipped")
            return

    t0 = time.time()
    collist = ", ".join(q(c) for c in cols)
    copy_sql = "FROM STDIN WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')"

    if mode == "replace":
        cur.execute(f"DROP TABLE IF EXISTS {full} CASCADE")

    # always add lineage columns for IoT data
    extra = ", _batch_id TEXT, _loaded_at TIMESTAMP DEFAULT now()"
    cur.execute(
        f"CREATE TABLE IF NOT EXISTS {full} "
        f"({', '.join(q(c) + ' TEXT' for c in cols)}{extra})"
    )

    # check for schema drift
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name=%s",
        (SCHEMA, table),
    )
    have = {r[0] for r in cur.fetchall()}
    missing = [c for c in cols if c not in have]
    if missing:
        raise RuntimeError(
            f"{path.name}: columns {missing} are not in {table}. "
            f"Reload the baseline with --mode replace if the file layout changed."
        )

    # load via temp table so we can stamp _batch_id
    cur.execute("DROP TABLE IF EXISTS _stg_incoming")
    cur.execute(
        f"CREATE TEMP TABLE _stg_incoming ({', '.join(q(c) + ' TEXT' for c in cols)})"
    )
    with open(path, "rb") as f:
        cur.copy_expert(f"COPY _stg_incoming ({collist}) {copy_sql}", f)
    cur.execute(
        f"INSERT INTO {full} ({collist}, _batch_id) "
        f"SELECT {collist}, %s FROM _stg_incoming",
        (batch_id,),
    )
    loaded = cur.rowcount
    cur.execute("DROP TABLE _stg_incoming")

    cur.execute(f"SELECT COUNT(*) FROM {full}")
    after = cur.fetchone()[0]
    secs = round(time.time() - t0, 2)
    cur.execute(
        "INSERT INTO load_metrics "
        "(batch_id, table_name, source_file, mode, rows_loaded, table_rows_after, seconds) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s)",
        (batch_id, table, path.name, mode, loaded, after, secs),
    )
    print(
        f"{table:18s} {path.name:36s} loaded {loaded:>9,} rows, "
        f"table now {after:>9,}  ({secs}s)"
    )


def main():
    ap = argparse.ArgumentParser(description="Phase 3: load IoT CSV into Postgres staging")
    ap.add_argument(
        "--mode", choices=["replace", "append"], default="replace",
        help="replace = drop & reload (baseline); append = add new batch rows",
    )
    ap.add_argument("--batch-id", default=None, help="batch name (default: initial / timestamp)")
    ap.add_argument("--data-dir", type=Path, default=DATA_DIR)
    a = ap.parse_args()

    batch = a.batch_id or (
        "initial" if a.mode == "replace"
        else datetime.now().strftime("batch_%Y%m%d_%H%M%S")
    )

    files = FILE_SETS["iot"]
    missing = [f for f, _ in files if not (a.data_dir / f).exists()]
    if missing:
        print(f"ERROR: missing files in {a.data_dir}: {missing}")
        return 1

    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(f"SET search_path TO {q(SCHEMA)}")
            ensure_metrics_table(cur)
            for fname, table in files:
                load_one(cur, a.data_dir / fname, table, a.mode, batch)
    finally:
        conn.close()

    print(f"staging load OK (set 'iot', batch '{batch}', mode {a.mode})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
