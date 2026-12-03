#!/usr/bin/env python3
"""
export_inventory.py  -  Phase 2 serving layer: DuckDB  ->  CSV files for Power BI  +  Postgres `star` schema for Superset

Runs after build_inventory_metrics.py. On every run it replaces, in both places:
  shared dims      DimDate (now extends to the last expiry date), DimLocation (warehouse cities added)
  Phase 2 dims     DimWarehouse, DimPlant, DimCarrier, DimBatch, DimInventoryProfile
  Phase 2 facts    FactInventorySnapshot, FactShipment, FactProduction
  Phase 2 metrics  AggStockStatusDaily, AggExpiryRisk, AggFEFOMonthly, AggFEFOExceptions

* CSVs go to bi_exports\\<Table>.csv (same folder and naming as the Phase 1 exports).
* FactInventorySnapshot gets an extra SnapshotDate column (DATE) in both outputs. In Postgres the table is
  PARTITIONED BY RANGE (SnapshotDate), one partition per month, so a query for one month only reads that month.
* Postgres load uses COPY (fast), all tables in ONE transaction: Superset never sees a half-written schema.
* Phase 1 tables in `star` (FactSales, FactDemand, DimMedicine, ...) are not touched.

usage (from the scripts folder):
  python export_inventory.py              # CSV + Postgres
  python export_inventory.py --csv-only   # only the Power BI CSVs (no Docker needed)
"""

import argparse
import logging
import os
import sys
import time
from datetime import date
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
WAREHOUSE = os.getenv("WAREHOUSE_DB", str(Path(__file__).resolve().parent / "warehouse.duckdb"))
EXPORT_DIR = Path(os.getenv("BI_EXPORT_DIR", ROOT / "bi_exports"))
PG = dict(
    host=os.getenv("PGHOST", "localhost"),
    port=int(os.getenv("PGPORT", "5433")),
    user=os.getenv("PGUSER", "dwh_user"),
    password=os.getenv("PGPASSWORD", "dwh_pass"),
    dbname=os.getenv("PGDATABASE", "staging"),
)
PG_SCHEMA = os.getenv("PG_STAR_SCHEMA", "star")

TABLES = ["DimDate", "DimLocation", "DimWarehouse", "DimPlant", "DimCarrier", "DimBatch", "DimInventoryProfile",
          "FactInventorySnapshot", "FactShipment", "FactProduction",
          "AggStockStatusDaily", "AggExpiryRisk", "AggFEFOMonthly", "AggFEFOExceptions"]
PARTITIONED = "FactInventorySnapshot"
PRIMARY_KEYS = {
    "DimDate": ["DateKey"], "DimLocation": ["LocationKey"], "DimWarehouse": ["WarehouseKey"],
    "DimPlant": ["PlantKey"], "DimCarrier": ["CarrierKey"], "DimBatch": ["BatchKey"],
    "DimInventoryProfile": ["InventoryProfileKey"], "FactShipment": ["ShipmentID", "ShipmentLineNumber"],
    "FactProduction": ["ManufacturingOrderID"],
    "FactInventorySnapshot": ["InventorySnapshotID", "SnapshotDate"],   # partition key must be in the PK
}
INDEXES = {
    "FactInventorySnapshot": ["WarehouseKey", "MedKey", "SnapshotDateKey"],
    "AggStockStatusDaily": ["DateKey", "WarehouseKey"],
    "AggExpiryRisk": ["DateKey", "WarehouseKey"],
}
log = logging.getLogger("export_inventory")


def query_for(table):
    if table == PARTITIONED:
        return (f"SELECT *, CAST(strptime(CAST(SnapshotDateKey AS VARCHAR), '%Y%m%d') AS DATE) AS SnapshotDate "
                f"FROM {table} ORDER BY SnapshotDateKey")
    return f"SELECT * FROM {table}"


def pg_type(duck_type):
    t = duck_type.upper()
    if t.startswith("DECIMAL"):
        return t.replace("DECIMAL", "NUMERIC")
    return {"TINYINT": "SMALLINT", "SMALLINT": "SMALLINT", "INTEGER": "INTEGER", "BIGINT": "BIGINT",
            "HUGEINT": "NUMERIC(38,0)", "DOUBLE": "DOUBLE PRECISION", "FLOAT": "REAL", "DATE": "DATE",
            "BOOLEAN": "BOOLEAN", "TIMESTAMP": "TIMESTAMP"}.get(t, "TEXT")


def q(name):
    return '"' + name + '"'


def export_csv(con):
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    shapes = {}
    for t in TABLES:
        t0 = time.time()
        path = (EXPORT_DIR / f"{t}.csv").as_posix()
        con.execute(f"COPY ({query_for(t)}) TO '{path}' (HEADER, DELIMITER ',')")
        cols = con.execute(f"DESCRIBE {query_for(t)}").fetchall()
        n = con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        shapes[t] = (cols, n)
        log.info("csv  %-22s %9s rows  -> %s  (%.1fs)", t, f"{n:,}", path, time.time() - t0)
    return shapes


def export_postgres(con, shapes):
    import psycopg2
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {PG_SCHEMA}")
            for t in TABLES:
                t0 = time.time()
                cols, n = shapes[t]
                full = f"{PG_SCHEMA}.{q(t)}"
                cur.execute(f"DROP TABLE IF EXISTS {full} CASCADE")
                coldefs = ", ".join(f"{q(c[0])} {pg_type(c[1])}" for c in cols)
                pk = PRIMARY_KEYS.get(t)
                pk_sql = f", PRIMARY KEY ({', '.join(q(c) for c in pk)})" if pk else ""
                if t == PARTITIONED:
                    cur.execute(f"CREATE TABLE {full} ({coldefs}{pk_sql}) PARTITION BY RANGE ({q('SnapshotDate')})")
                    lo, hi = con.execute("SELECT MIN(SnapshotDateKey), MAX(SnapshotDateKey) FROM FactInventorySnapshot"
                                         ).fetchone()
                    if lo is not None:
                        y, m = lo // 10000, (lo // 100) % 100
                        while y * 100 + m <= hi // 100:
                            ny, nm = (y + 1, 1) if m == 12 else (y, m + 1)
                            part = f"{PG_SCHEMA}.{q(f'{t}_{y}_{m:02d}')}"
                            cur.execute(f"CREATE TABLE {part} PARTITION OF {full} FOR VALUES FROM "
                                        f"('{date(y, m, 1)}') TO ('{date(ny, nm, 1)}')")
                            y, m = ny, nm
                    cur.execute(f"CREATE TABLE {PG_SCHEMA}.{q(t + '_default')} PARTITION OF {full} DEFAULT")
                else:
                    cur.execute(f"CREATE TABLE {full} ({coldefs}{pk_sql})")
                with open(EXPORT_DIR / f"{t}.csv", "rb") as f:
                    cur.copy_expert(f"COPY {full} ({', '.join(q(c[0]) for c in cols)}) "
                                    f"FROM STDIN WITH (FORMAT csv, HEADER true)", f)
                for col in INDEXES.get(t, []):
                    cur.execute(f"CREATE INDEX ON {full} ({q(col)})")
                cur.execute(f"SELECT COUNT(*) FROM {full}")
                got = cur.fetchone()[0]
                if got != n:
                    raise RuntimeError(f"{t}: DuckDB has {n:,} rows but Postgres received {got:,}")
                log.info("pg   %-22s %9s rows  -> %s  (%.1fs)", t, f"{got:,}", full, time.time() - t0)
            cur.execute(f"ANALYZE")
    finally:
        conn.close()


def main():
    ap = argparse.ArgumentParser(description="Export the Phase 2 mart to bi_exports CSVs and the Postgres star schema")
    ap.add_argument("--csv-only", action="store_true", help="write the CSVs only, skip Postgres")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", stream=sys.stdout)
    con = duckdb.connect(WAREHOUSE, read_only=True)
    try:
        missing = [t for t in TABLES if con.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE lower(table_name) = lower(?)", [t]).fetchone()[0] == 0]
        if missing:
            log.error("tables %s not found in %s. Run build_inventory_mart.py and build_inventory_metrics.py first.",
                      missing, WAREHOUSE)
            return 1
        shapes = export_csv(con)
        if not a.csv_only:
            export_postgres(con, shapes)
    except Exception as e:
        log.error("EXPORT FAILED: %s", e)
        return 1
    finally:
        con.close()
    log.info("inventory export OK (%d tables%s)", len(TABLES), "" if a.csv_only else ", CSV + Postgres")
    return 0


if __name__ == "__main__":
    sys.exit(main())
