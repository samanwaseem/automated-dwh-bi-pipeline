#!/usr/bin/env python3
"""
export_coldchain.py  -  Phase 3 serving layer: DuckDB  ->  CSV files for Power BI  +  Postgres `star` schema for Superset

Runs after build_coldchain_mart.py. On every run it replaces, in both places:
  Phase 3 dims     DimTime, DimDevice, DimStorageZone, DimTelemetryProfile
  Phase 3 facts    FactIoTTelemetry, FactHourlyThermalExposure

* CSVs go to bi_exports/<Table>.csv (same folder and naming as Phase 1 & 2 exports).
* Postgres load uses COPY (fast), all tables in ONE transaction: Superset never sees a half-written schema.
* Phase 1/2 tables in `star` are not touched.

usage (from the scripts folder):
  python export_coldchain.py              # CSV + Postgres
  python export_coldchain.py --csv-only   # only the Power BI CSVs (no Docker needed)
"""

import argparse
import logging
import os
import sys
import time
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

TABLES = [
    "DimTime", "DimDevice", "DimStorageZone", "DimTelemetryProfile",
    "FactIoTTelemetry", "FactHourlyThermalExposure",
]
PRIMARY_KEYS = {
    "DimTime": ["TimeKey"],
    "DimDevice": ["DeviceKey"],
    "DimStorageZone": ["StorageZoneKey"],
    "DimTelemetryProfile": ["TelemetryProfileKey"],
    "FactIoTTelemetry": ["SensorReadingID"],
    "FactHourlyThermalExposure": ["HourlyExposureKey"],
}
INDEXES = {
    "FactIoTTelemetry": ["DateKey", "DeviceKey", "WarehouseKey", "StorageZoneKey"],
    "FactHourlyThermalExposure": ["DateKey", "DeviceKey", "WarehouseKey"],
}
log = logging.getLogger("export_coldchain")


def pg_type(duck_type):
    t = duck_type.upper()
    if t.startswith("DECIMAL"):
        return t.replace("DECIMAL", "NUMERIC")
    return {
        "TINYINT": "SMALLINT", "SMALLINT": "SMALLINT", "INTEGER": "INTEGER",
        "BIGINT": "BIGINT", "HUGEINT": "NUMERIC(38,0)",
        "DOUBLE": "DOUBLE PRECISION", "FLOAT": "REAL",
        "DATE": "DATE", "BOOLEAN": "BOOLEAN", "TIMESTAMP": "TIMESTAMP",
    }.get(t, "TEXT")


def q(name):
    return '"' + name + '"'


def export_csv(con):
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    shapes = {}
    for t in TABLES:
        t0 = time.time()
        path = (EXPORT_DIR / f"{t}.csv").as_posix()
        con.execute(f"COPY (SELECT * FROM {t}) TO '{path}' (HEADER, DELIMITER ',')")
        cols = con.execute(f"DESCRIBE {t}").fetchall()
        n = con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        shapes[t] = (cols, n)
        log.info("csv  %-30s %9s rows  -> %s  (%.1fs)", t, f"{n:,}", path, time.time() - t0)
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
                cur.execute(f"CREATE TABLE {full} ({coldefs}{pk_sql})")
                with open(EXPORT_DIR / f"{t}.csv", "rb") as f:
                    cur.copy_expert(
                        f"COPY {full} ({', '.join(q(c[0]) for c in cols)}) "
                        f"FROM STDIN WITH (FORMAT csv, HEADER true)", f
                    )
                for col in INDEXES.get(t, []):
                    cur.execute(f"CREATE INDEX ON {full} ({q(col)})")
                cur.execute(f"SELECT COUNT(*) FROM {full}")
                got = cur.fetchone()[0]
                if got != n:
                    raise RuntimeError(f"{t}: DuckDB has {n:,} rows but Postgres received {got:,}")
                log.info("pg   %-30s %9s rows  -> %s  (%.1fs)", t, f"{got:,}", full, time.time() - t0)
            cur.execute("ANALYZE")
    finally:
        conn.close()


def main():
    ap = argparse.ArgumentParser(
        description="Export the Phase 3 cold chain mart to bi_exports CSVs and the Postgres star schema"
    )
    ap.add_argument("--csv-only", action="store_true", help="write the CSVs only, skip Postgres")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", stream=sys.stdout)

    con = duckdb.connect(WAREHOUSE, read_only=True)
    try:
        missing = [
            t for t in TABLES
            if con.execute(
                "SELECT COUNT(*) FROM information_schema.tables WHERE lower(table_name) = lower(?)", [t]
            ).fetchone()[0] == 0
        ]
        if missing:
            log.error(
                "tables %s not found in %s. Run build_coldchain_mart.py first.",
                missing, WAREHOUSE,
            )
            return 1
        shapes = export_csv(con)
        if not a.csv_only:
            export_postgres(con, shapes)
    except Exception as e:
        log.error("EXPORT FAILED: %s", e)
        return 1
    finally:
        con.close()

    log.info("cold chain export OK (%d tables%s)", len(TABLES), "" if a.csv_only else ", CSV + Postgres")
    return 0


if __name__ == "__main__":
    sys.exit(main())
