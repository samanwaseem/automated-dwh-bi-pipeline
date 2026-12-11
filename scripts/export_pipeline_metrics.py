#!/usr/bin/env python3
"""
export_pipeline_metrics.py  -  Phase 2 DE observability export (batch ingestion + storage) for Power BI.
Copies Postgres load_metrics and staging_check_results to bi_exports CSVs, and appends a storage snapshot
(rows and MB per table, labelled by batch) to bi_exports/StorageMetrics.csv.
usage (from the scripts folder):  python export_pipeline_metrics.py --batch refresh1
"""
import argparse
import csv
import logging
import os
import sys
from datetime import datetime
from pathlib import Path

import duckdb
import psycopg2

HERE = Path(__file__).resolve().parent
WAREHOUSE = os.getenv("WAREHOUSE_DB", str(HERE / "warehouse.duckdb"))
EXPORT_DIR = Path(os.getenv("BI_EXPORT_DIR", HERE.parent / "bi_exports"))
PG = dict(host=os.getenv("PGHOST", "localhost"), port=int(os.getenv("PGPORT", "5433")),
          user=os.getenv("PGUSER", "dwh_user"), password=os.getenv("PGPASSWORD", "dwh_pass"),
          dbname=os.getenv("PGDATABASE", "staging"))
DUCK_TABLES = ["FactInventorySnapshot", "FactShipment", "FactProduction", "DimWarehouse", "DimPlant", "DimCarrier",
               "DimBatch", "DimInventoryProfile", "DimMedicine", "DimDate", "DimLocation",
               "AggStockStatusDaily", "AggExpiryRisk", "AggFEFOMonthly", "AggFEFOExceptions"]
STG_TABLES = {"stg_manufacturing": "02 Manufacturing", "stg_delivery": "03 Delivery", "stg_warehouse": "04 Warehouse"}
STORAGE_COLS = ["batch_label", "captured_at", "layer", "table_name", "source_domain", "row_count", "size_mb",
                "min_date", "max_date"]
log = logging.getLogger("pipeline_metrics")


def copy_table(cur, table, out):
    cur.execute("SELECT to_regclass(%s)", (table,))
    if cur.fetchone()[0] is None:
        log.warning("%s does not exist yet, skipped", table)
        return
    with open(out, "w", encoding="utf-8", newline="") as f:
        cur.copy_expert(f"COPY (SELECT * FROM {table}) TO STDOUT WITH (FORMAT csv, HEADER true)", f)
    log.info("wrote %s", out.name)


def storage_rows(cur, batch, now):
    rows = []
    for t, domain in STG_TABLES.items():
        cur.execute("SELECT to_regclass(%s)", (t,))
        if cur.fetchone()[0] is None:
            continue
        cur.execute(f"SELECT COUNT(*), pg_total_relation_size('{t}') / 1048576.0 FROM {t}")
        n, mb = cur.fetchone()
        rows.append([batch, now, "staging (Postgres)", t, domain, n, round(float(mb), 3), "", ""])
    con = duckdb.connect(WAREHOUSE, read_only=True)
    try:
        have = {r[0] for r in con.execute("SELECT table_name FROM duckdb_tables()").fetchall()}
        total = sum(con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in DUCK_TABLES if t in have) or 1
        file_mb = os.path.getsize(WAREHOUSE) / 1048576.0
        for t in DUCK_TABLES:
            if t not in have:
                continue
            n = con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            lo = hi = ""
            if t == "FactInventorySnapshot":
                lo, hi = con.execute("SELECT MIN(SnapshotDateKey), MAX(SnapshotDateKey) FROM FactInventorySnapshot").fetchone()
            domain = "04 Warehouse" if "Inventory" in t or t.startswith("Agg") else \
                     "03 Delivery" if t in ("FactShipment", "DimCarrier") else \
                     "02 Manufacturing" if t in ("FactProduction", "DimPlant", "DimBatch") else "Conformed dims"
            # DuckDB has no per-table size, so the file size is shared out by row share (an estimate)
            rows.append([batch, now, "warehouse (DuckDB)", t, domain, n, round(file_mb * n / total, 3), lo, hi])
    finally:
        con.close()
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch", default="manual", help="label stored with the storage snapshot, e.g. refresh1")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", stream=sys.stdout)
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    now = datetime.now().replace(microsecond=0)
    conn = psycopg2.connect(**PG)
    try:
        with conn.cursor() as cur:
            copy_table(cur, "load_metrics", EXPORT_DIR / "LoadMetrics.csv")
            copy_table(cur, "staging_check_results", EXPORT_DIR / "StagingChecks.csv")
            rows = storage_rows(cur, a.batch, now)
    finally:
        conn.close()
    out = EXPORT_DIR / "StorageMetrics.csv"
    new = not out.exists()
    with open(out, "a", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(STORAGE_COLS)
        w.writerows(rows)
    log.info("appended %d storage rows to %s", len(rows), out.name)
    for r in rows:
        print(f"{r[2]:20s} {r[3]:24s} {r[5]:>10,} rows {r[6]:>9.2f} MB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
