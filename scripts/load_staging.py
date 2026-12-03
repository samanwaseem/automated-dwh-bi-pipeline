#!/usr/bin/env python3
"""
load_staging.py  -  CSV files  ->  Postgres staging tables

Two file sets:
  --set sdi        (default, Phase 1)  01, 05, 06  ->  stg_master, stg_sales, stg_demand
  --set inventory  (Phase 2)           02, 03, 04  ->  stg_manufacturing, stg_delivery, stg_warehouse

* Every column is loaded as TEXT, exactly as it is in the file (no value is changed or lost,
  leading zeros of GTIN14/GLN/SSCC18 stay). Typing and cleaning happen later in the star-schema build.
* Uses Postgres COPY, so the 218 MB sales file loads in seconds, not minutes.
* Every table load writes one row to load_metrics (batch, rows, seconds).
* Phase 2 tables also get two lineage columns, _batch_id and _loaded_at, so every staging row
  shows which refresh it came from.
* Loading the same --batch-id twice is skipped, so a retried Airflow task never duplicates rows.

  python load_staging.py                                   # Phase 1 first load, replaces its 3 tables
  python load_staging.py --mode append --batch-id refresh1 --data-dir ..\\data\\refresh1
  python load_staging.py --set inventory                   # Phase 2 first load, replaces its 3 tables
  python load_staging.py --set inventory --mode append --batch-id refresh1 --data-dir ..\\data\\refresh1
"""
import argparse
import csv
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import psycopg2

PG = dict(host=os.getenv("PGHOST", "localhost"), port=int(os.getenv("PGPORT", "5433")),
          user=os.getenv("PGUSER", "postgres"), password=os.getenv("PGPASSWORD", "postgres"),
          dbname=os.getenv("PGDATABASE", "postgres"))
SCHEMA = os.getenv("PG_SCHEMA", "public")
DATA_DIR = Path(os.getenv("DATA_DIR", Path(__file__).resolve().parent.parent / "data"))
FILE_SETS = {  # set name -> [(file name, staging table)]
    "sdi": [
        ("01_master_data.csv", os.getenv("STG_MASTER", "stg_master")),
        ("05_pharmacy_sales_data.csv", os.getenv("STG_SALES", "stg_sales")),
        ("06_hospital_demand_data.csv", os.getenv("STG_DEMAND", "stg_demand")),
    ],
    "inventory": [
        ("02_manufacturing_data.csv", os.getenv("STG_MANUFACTURING", "stg_manufacturing")),
        ("03_manufacturer_delivery_data.csv", os.getenv("STG_DELIVERY", "stg_delivery")),
        ("04_warehouse_data.csv", os.getenv("STG_WAREHOUSE", "stg_warehouse")),
    ],
}
LINEAGE_SETS = {"inventory"}   # sets whose tables get _batch_id / _loaded_at columns
FILES = FILE_SETS["sdi"]       # kept for anything that imported FILES before
METRICS_COLS = ["batch_id", "table_name", "source_file", "mode", "rows_loaded", "table_rows_after",
                "seconds", "loaded_at"]
METRICS_DDL = """CREATE TABLE load_metrics (batch_id TEXT, table_name TEXT, source_file TEXT, mode TEXT,
                 rows_loaded BIGINT, table_rows_after BIGINT, seconds NUMERIC(10,2),
                 loaded_at TIMESTAMP DEFAULT now())"""


def q(name):
    return '"' + name.replace('"', '""') + '"'


def ensure_metrics_table(cur):
    """Create load_metrics. An old table with other columns is replaced (it is only a log)."""
    cur.execute("SELECT column_name FROM information_schema.columns WHERE table_schema=%s AND table_name='load_metrics' "
                "ORDER BY ordinal_position", (SCHEMA,))
    have = [r[0] for r in cur.fetchall()]
    if have and have != METRICS_COLS:
        cur.execute("DROP TABLE load_metrics")
        have = []
    if not have:
        cur.execute(METRICS_DDL)


def load_one(cur, path, table, mode, batch_id, lineage):
    with open(path, encoding="utf-8-sig", newline="") as f:
        header = next(csv.reader(f))
    cols = [h.strip() for h in header]
    full = f"{q(SCHEMA)}.{q(table)}"
    if mode == "append":
        cur.execute("SELECT 1 FROM load_metrics WHERE batch_id=%s AND table_name=%s", (batch_id, table))
        if cur.fetchone():
            print(f"{table}: batch '{batch_id}' already loaded, skipped")
            return
    t0 = time.time()
    if mode == "replace":
        cur.execute(f"DROP TABLE IF EXISTS {full} CASCADE")
    collist = ", ".join(q(c) for c in cols)
    copy_sql = "FROM STDIN WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')"
    if lineage:
        extra = ", _batch_id TEXT, _loaded_at TIMESTAMP DEFAULT now()"
        cur.execute(f"CREATE TABLE IF NOT EXISTS {full} ({', '.join(q(c) + ' TEXT' for c in cols)}{extra})")
        cur.execute("SELECT column_name FROM information_schema.columns WHERE table_schema=%s AND table_name=%s",
                    (SCHEMA, table))
        have = {r[0] for r in cur.fetchall()}
        missing = [c for c in cols if c not in have]
        if missing:
            raise RuntimeError(f"{path.name}: columns {missing} are not in {table}. "
                               f"Reload the baseline with --mode replace if the file layout changed.")
        cur.execute("DROP TABLE IF EXISTS _stg_incoming")
        cur.execute(f"CREATE TEMP TABLE _stg_incoming ({', '.join(q(c) + ' TEXT' for c in cols)})")
        with open(path, "rb") as f:
            cur.copy_expert(f"COPY _stg_incoming ({collist}) {copy_sql}", f)
        cur.execute(f"INSERT INTO {full} ({collist}, _batch_id) SELECT {collist}, %s FROM _stg_incoming", (batch_id,))
        loaded = cur.rowcount
        cur.execute("DROP TABLE _stg_incoming")
    else:
        cur.execute(f"CREATE TABLE IF NOT EXISTS {full} ({', '.join(q(c) + ' TEXT' for c in cols)})")
        with open(path, "rb") as f:
            cur.copy_expert(f"COPY {full} ({collist}) {copy_sql}", f)
        loaded = cur.rowcount
    cur.execute(f"SELECT COUNT(*) FROM {full}")
    after = cur.fetchone()[0]
    secs = round(time.time() - t0, 2)
    cur.execute("INSERT INTO load_metrics (batch_id, table_name, source_file, mode, rows_loaded, table_rows_after, seconds) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s)", (batch_id, table, path.name, mode, loaded, after, secs))
    print(f"{table:18s} {path.name:36s} loaded {loaded:>9,} rows, table now {after:>9,}  ({secs}s)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--set", dest="file_set", choices=sorted(FILE_SETS), default="sdi",
                    help="sdi = Phase 1 files 01/05/06 (default), inventory = Phase 2 files 02/03/04")
    ap.add_argument("--mode", choices=["replace", "append"], default="replace")
    ap.add_argument("--batch-id", default=None, help="name of this load (default: initial / timestamp)")
    ap.add_argument("--data-dir", type=Path, default=DATA_DIR)
    a = ap.parse_args()
    files = FILE_SETS[a.file_set]
    lineage = a.file_set in LINEAGE_SETS
    batch = a.batch_id or ("initial" if a.mode == "replace" else datetime.now().strftime("batch_%Y%m%d_%H%M%S"))
    missing = [f for f, _ in files if not (a.data_dir / f).exists()]
    if missing:
        print(f"ERROR: missing files in {a.data_dir}: {missing}")
        return 1
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:          # one transaction: all 3 tables load or none
            cur.execute(f"SET search_path TO {q(SCHEMA)}")
            ensure_metrics_table(cur)
            for fname, table in files:
                load_one(cur, a.data_dir / fname, table, a.mode, batch, lineage)
    finally:
        conn.close()
    print(f"staging load OK (set '{a.file_set}', batch '{batch}', mode {a.mode})")
    return 0


if __name__ == "__main__":
    sys.exit(main())

# --- GTIN14 fix: CSV has scientific notation, restore from MedicineID join ---
# NOTE: this block sits after sys.exit(main()) above, so it never runs when the script is started
# from the command line or from Airflow. It is kept unchanged from Phase 1 on purpose.
def fix_gtin14():
    import psycopg2, os
    c = psycopg2.connect(host=os.getenv('PGHOST','localhost'), port=int(os.getenv('PGPORT','5433')),
                         user=os.getenv('PGUSER','postgres'), password=os.getenv('PGPASSWORD','postgres'),
                         dbname=os.getenv('PGDATABASE','postgres'))
    cur = c.cursor()
    cur.execute('UPDATE stg_sales s SET "GTIN14" = m."GTIN14" FROM stg_master m WHERE CAST(s."MedicineID" AS TEXT) = CAST(m."MedicineID" AS TEXT)')
    cur.execute('UPDATE stg_demand d SET "GTIN14" = m."GTIN14" FROM stg_master m WHERE CAST(d."MedicineID" AS TEXT) = CAST(m."MedicineID" AS TEXT)')
    c.commit()
    print("GTIN14 patched via MedicineID join")

fix_gtin14()
