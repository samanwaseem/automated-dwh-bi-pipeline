#!/usr/bin/env python3
"""
coldchain_observability.py  -  Pipeline & Ingestion Observability Metrics for Phase 3

Runs after export_coldchain.py. Collects three categories of metrics that
Dashboard 3 (Streaming Ingestion Observability) depends on:

  1. Batch Ingestion   read load_metrics from Postgres (written by load_coldchain_staging.py)
                       and write to DuckDB ColdChainLoadMetrics table

  2. Storage           Postgres staging table sizes/row counts + DuckDB star-schema table
                       row counts + warehouse.duckdb file size

  3. Query Benchmarks  run Phase 3 analytical queries 3× each, record median/p95 runtimes

All three datasets land in DuckDB (ColdChainLoadMetrics, ColdChainStorageMetrics,
ColdChainQueryMetrics) AND are exported to the Postgres 'star' schema so Superset
dashboards can read them.

Design follows M1's export_de_metrics.py pattern but writes to DuckDB + Postgres
instead of an Excel file.

usage (from the scripts folder):
  python coldchain_observability.py           # full capture
  python coldchain_observability.py --skip-pg # DuckDB only (no Docker needed)
"""
import argparse
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

SCRIPTS_DIR = Path(__file__).resolve().parent
ROOT_DIR = SCRIPTS_DIR.parent
WAREHOUSE = os.getenv("WAREHOUSE_DB", str(SCRIPTS_DIR / "warehouse.duckdb"))
EXPORT_DIR = Path(os.getenv("BI_EXPORT_DIR", ROOT_DIR / "bi_exports"))

PG = dict(
    host=os.getenv("PGHOST", "localhost"),
    port=int(os.getenv("PGPORT", "5433")),
    user=os.getenv("PGUSER", "dwh_user"),
    password=os.getenv("PGPASSWORD", "dwh_pass"),
    dbname=os.getenv("PGDATABASE", "staging"),
)
PG_STAR_SCHEMA = os.getenv("PG_STAR_SCHEMA", "star")

log = logging.getLogger("coldchain_observability")

# ───────────────────────────────────────────────────────── DDL

LOAD_METRICS_DDL = """
CREATE TABLE IF NOT EXISTS ColdChainLoadMetrics (
    MetricID        INTEGER PRIMARY KEY,
    BatchID         VARCHAR(40) NOT NULL,
    TableName       VARCHAR(100) NOT NULL,
    SourceFile      VARCHAR(200),
    LoadMode        VARCHAR(20),
    RowsLoaded      BIGINT,
    TableRowsAfter  BIGINT,
    LoadDurationSec DECIMAL(10,2),
    LoadedAtUTC     TIMESTAMP,
    CapturedAtUTC   TIMESTAMP NOT NULL
)
"""

STORAGE_METRICS_DDL = """
CREATE TABLE IF NOT EXISTS ColdChainStorageMetrics (
    MetricID          INTEGER PRIMARY KEY,
    CapturedAtUTC     TIMESTAMP NOT NULL,
    Layer             VARCHAR(40) NOT NULL,
    TableName         VARCHAR(100) NOT NULL,
    RowCount          BIGINT NOT NULL,
    SizeMB            DECIMAL(12,2),
    DuckDBFileSizeMB  DECIMAL(12,2)
)
"""

QUERY_METRICS_DDL = """
CREATE TABLE IF NOT EXISTS ColdChainQueryMetrics (
    MetricID        INTEGER PRIMARY KEY,
    CapturedAtUTC   TIMESTAMP NOT NULL,
    QueryName       VARCHAR(100) NOT NULL,
    QuerySQL        VARCHAR,
    Runs            SMALLINT NOT NULL,
    MedianMs        DECIMAL(12,2),
    AvgMs           DECIMAL(12,2),
    MinMs           DECIMAL(12,2),
    MaxMs           DECIMAL(12,2),
    RowsReturned    BIGINT,
    Status          VARCHAR(20) NOT NULL,
    ErrorMessage    VARCHAR
)
"""

# ──────────────────────────────────────────────── Phase 3 analytical queries

PHASE3_SQL_FILES = [
    "q4_excursion_rate_by_zone.sql",
    "q5_hourly_thermal_trend.sql",
    "q6_device_health.sql",
]

# ──────────────────────────────────────────────── 1. Batch Ingestion Metrics

def capture_load_metrics(pg_conn, duck_conn, now_utc):
    """Read load_metrics from Postgres, write to DuckDB ColdChainLoadMetrics."""
    log.info("Capturing batch ingestion metrics from Postgres load_metrics...")
    try:
        df = pd.read_sql(
            "SELECT batch_id, table_name, source_file, mode, rows_loaded, "
            "table_rows_after, seconds, loaded_at FROM load_metrics ORDER BY loaded_at",
            pg_conn,
        )
    except Exception as e:
        log.warning("Could not read load_metrics: %s", e)
        df = pd.DataFrame(columns=["batch_id", "table_name", "source_file", "mode",
                                    "rows_loaded", "table_rows_after", "seconds", "loaded_at"])

    if df.empty:
        log.info("  No load_metrics rows found")
        return 0

    # Remove timezone info for DuckDB
    for col in df.select_dtypes(include=["datetimetz"]).columns:
        df[col] = df[col].dt.tz_localize(None)

    duck_conn.execute("DELETE FROM ColdChainLoadMetrics")
    next_id = 1
    for _, row in df.iterrows():
        duck_conn.execute(
            "INSERT INTO ColdChainLoadMetrics VALUES (?,?,?,?,?,?,?,?,?,?)",
            [next_id, row["batch_id"], row["table_name"], row.get("source_file"),
             row.get("mode"), int(row["rows_loaded"]) if pd.notna(row["rows_loaded"]) else None,
             int(row["table_rows_after"]) if pd.notna(row["table_rows_after"]) else None,
             float(row["seconds"]) if pd.notna(row["seconds"]) else None,
             row["loaded_at"] if pd.notna(row["loaded_at"]) else None,
             now_utc],
        )
        next_id += 1

    log.info("  ColdChainLoadMetrics: %d rows written", len(df))
    return len(df)


# ──────────────────────────────────────────────── 2. Storage Metrics

def capture_storage_metrics(pg_conn, duck_conn, now_utc):
    """Capture Postgres staging + DuckDB star schema table sizes and row counts."""
    log.info("Capturing storage metrics...")
    rows = []

    # --- Postgres staging tables ---
    try:
        pg_df = pd.read_sql("""
            SELECT relname AS table_name,
                   n_live_tup AS approx_rows,
                   ROUND(pg_total_relation_size(relid) / 1048576.0, 2) AS size_mb
            FROM pg_stat_user_tables
            WHERE schemaname = 'public'
            ORDER BY relname
        """, pg_conn)
        for _, r in pg_df.iterrows():
            tname = r["table_name"]
            exact_cnt = pd.read_sql(f'SELECT COUNT(*) AS c FROM "{tname}"', pg_conn)["c"].iloc[0]
            rows.append({
                "layer": "Postgres (Staging)",
                "table_name": tname,
                "row_count": int(exact_cnt),
                "size_mb": float(r["size_mb"]),
            })
    except Exception as e:
        log.warning("Could not read Postgres table sizes: %s", e)

    # --- DuckDB star schema tables ---
    duck_file_mb = round(Path(WAREHOUSE).stat().st_size / (1024 * 1024), 2) if Path(WAREHOUSE).exists() else 0.0
    tables = [t[0] for t in duck_conn.execute("SHOW TABLES").fetchall()]
    for tname in sorted(tables):
        # Skip the observability tables themselves
        if tname.startswith("ColdChain") and tname.endswith("Metrics"):
            continue
        cnt = duck_conn.execute(f'SELECT COUNT(*) FROM "{tname}"').fetchone()[0]
        rows.append({
            "layer": "DuckDB (Star Schema)",
            "table_name": tname,
            "row_count": int(cnt),
            "size_mb": duck_file_mb,
        })

    duck_conn.execute("DELETE FROM ColdChainStorageMetrics")
    for i, r in enumerate(rows, 1):
        duck_conn.execute(
            "INSERT INTO ColdChainStorageMetrics VALUES (?,?,?,?,?,?,?)",
            [i, now_utc, r["layer"], r["table_name"], r["row_count"],
             r["size_mb"], duck_file_mb],
        )

    log.info("  ColdChainStorageMetrics: %d rows (%d Postgres + %d DuckDB)",
             len(rows),
             sum(1 for r in rows if r["layer"].startswith("Postgres")),
             sum(1 for r in rows if r["layer"].startswith("DuckDB")))
    return len(rows)


# ──────────────────────────────────────────────── 3. Query Benchmarks

def capture_query_metrics_ro(bench_conn, now_utc, runs=3):
    """Benchmark Phase 3 analytical queries on a read-only connection.

    Returns a list of result dicts (not written to DuckDB here — caller writes them).
    Each query runs independently so one failure doesn't cascade.
    """
    log.info("Benchmarking %d Phase 3 queries (%d runs each)...", len(PHASE3_SQL_FILES), runs)
    results = []

    for fname in PHASE3_SQL_FILES:
        fpath = SCRIPTS_DIR / fname
        if not fpath.exists():
            results.append({
                "query_name": fname, "query_sql": "",
                "runs": 0, "median_ms": None, "avg_ms": None,
                "min_ms": None, "max_ms": None,
                "rows_returned": 0, "status": "MISSING", "error": f"File {fname} not found",
            })
            log.warning("  %-35s  MISSING", fname)
            continue

        sql = fpath.read_text(encoding="utf-8")
        times_ms = []
        row_count = 0
        status = "SUCCESS"
        error_msg = ""

        for _ in range(runs):
            t0 = time.perf_counter()
            try:
                res = bench_conn.execute(sql).fetchall()
                row_count = len(res)
                times_ms.append((time.perf_counter() - t0) * 1000.0)
            except Exception as e:
                status = "ERROR"
                error_msg = str(e)
                break

        if times_ms:
            s = pd.Series(times_ms)
            results.append({
                "query_name": fname,
                "query_sql": sql.strip()[:500],
                "runs": len(times_ms),
                "median_ms": round(s.median(), 2),
                "avg_ms": round(s.mean(), 2),
                "min_ms": round(s.min(), 2),
                "max_ms": round(s.max(), 2),
                "rows_returned": row_count,
                "status": status,
                "error": "",
            })
            log.info("  %-35s %8.1f ms median  %6d rows  %s",
                     fname, s.median(), row_count, status)
        else:
            results.append({
                "query_name": fname, "query_sql": sql.strip()[:500],
                "runs": 0, "median_ms": None, "avg_ms": None,
                "min_ms": None, "max_ms": None,
                "rows_returned": 0, "status": status, "error": error_msg,
            })
            log.warning("  %-35s  FAILED: %s", fname, error_msg)

    return results


# ──────────────────────────────────────────────── Export to Postgres star schema

def export_to_postgres(duck_conn):
    """Export ColdChain*Metrics tables to the Postgres star schema for Superset."""
    import psycopg2
    log.info("Exporting observability tables to Postgres star schema...")

    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    obs_tables = ["ColdChainLoadMetrics", "ColdChainStorageMetrics", "ColdChainQueryMetrics"]

    # First export CSVs from DuckDB
    for t in obs_tables:
        path = (EXPORT_DIR / f"{t}.csv").as_posix()
        duck_conn.execute(f"COPY (SELECT * FROM {t}) TO '{path}' (HEADER, DELIMITER ',')")
        n = duck_conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        log.info("  csv  %-35s %5d rows  -> %s", t, n, path)

    # Then load into Postgres
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {PG_STAR_SCHEMA}")
            for t in obs_tables:
                cols = duck_conn.execute(f"DESCRIBE {t}").fetchall()
                full = f'{PG_STAR_SCHEMA}."{t}"'
                cur.execute(f"DROP TABLE IF EXISTS {full} CASCADE")

                type_map = {
                    "INTEGER": "INTEGER", "BIGINT": "BIGINT", "SMALLINT": "SMALLINT",
                    "VARCHAR": "TEXT", "BOOLEAN": "BOOLEAN", "TIMESTAMP": "TIMESTAMP",
                    "DOUBLE": "DOUBLE PRECISION", "FLOAT": "REAL",
                }
                col_defs = []
                for c in cols:
                    cname, ctype = c[0], c[1].upper()
                    pg_t = "TEXT"
                    if ctype.startswith("DECIMAL") or ctype.startswith("NUMERIC"):
                        pg_t = ctype.replace("DECIMAL", "NUMERIC")
                    elif ctype.startswith("VARCHAR"):
                        pg_t = "TEXT"
                    else:
                        pg_t = type_map.get(ctype, "TEXT")
                    col_defs.append(f'"{cname}" {pg_t}')

                cur.execute(f"CREATE TABLE {full} ({', '.join(col_defs)}, PRIMARY KEY (\"MetricID\"))")

                csv_path = EXPORT_DIR / f"{t}.csv"
                with open(csv_path, "rb") as f:
                    col_names = ", ".join(f'"{c[0]}"' for c in cols)
                    cur.copy_expert(f"COPY {full} ({col_names}) FROM STDIN WITH (FORMAT csv, HEADER true)", f)

                n = cur.execute(f"SELECT COUNT(*) FROM {full}")
                got = cur.fetchone()[0]
                log.info("  pg   %-35s %5d rows  -> %s", t, got, full)

            cur.execute("ANALYZE")
    finally:
        conn.close()


# ──────────────────────────────────────────────── Main

def main():
    ap = argparse.ArgumentParser(description="Phase 3 pipeline & ingestion observability metrics")
    ap.add_argument("--skip-pg", action="store_true", help="DuckDB only, skip Postgres export")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", stream=sys.stdout)
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)  # naive UTC for DuckDB

    # Connect to DuckDB
    duck_conn = duckdb.connect(WAREHOUSE)

    # Check prerequisite tables exist
    have = {r[0].lower() for r in duck_conn.execute("SELECT table_name FROM information_schema.tables").fetchall()}
    if "factiottelemetry" not in have:
        log.error("FactIoTTelemetry not found in %s. Run build_coldchain_mart.py first.", WAREHOUSE)
        duck_conn.close()
        return 1

    # Phase A: Create tables + capture load & storage metrics
    duck_conn.execute("BEGIN")
    try:
        duck_conn.execute(LOAD_METRICS_DDL)
        duck_conn.execute(STORAGE_METRICS_DDL)
        duck_conn.execute(QUERY_METRICS_DDL)

        # Connect to Postgres for load_metrics + storage metrics
        pg_conn = None
        if not args.skip_pg:
            try:
                import psycopg2
                pg_conn = psycopg2.connect(**PG)
            except Exception as e:
                log.warning("Could not connect to Postgres: %s — skipping Postgres-dependent metrics", e)

        n_load = capture_load_metrics(pg_conn, duck_conn, now_utc) if pg_conn else 0
        n_storage = capture_storage_metrics(pg_conn, duck_conn, now_utc) if pg_conn else 0

        duck_conn.execute("COMMIT")
        if pg_conn:
            pg_conn.close()
    except Exception as e:
        try:
            duck_conn.execute("ROLLBACK")
        except Exception:
            pass
        log.error("OBSERVABILITY CAPTURE FAILED (load/storage): %s", e)
        duck_conn.close()
        return 1

    duck_conn.close()

    # Phase B: Benchmark queries on a separate read-only connection
    #          (DuckDB can't have two connections with different configs)
    bench_conn = duckdb.connect(WAREHOUSE, read_only=True)
    n_query = capture_query_metrics_ro(bench_conn, now_utc, runs=3)
    bench_conn.close()

    # Phase C: Write benchmark results back
    duck_conn2 = duckdb.connect(WAREHOUSE)
    duck_conn2.execute("BEGIN")
    try:
        duck_conn2.execute("DELETE FROM ColdChainQueryMetrics")
        for i, r in enumerate(n_query, 1):
            duck_conn2.execute(
                "INSERT INTO ColdChainQueryMetrics VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                [i, now_utc, r["query_name"], r["query_sql"], r["runs"],
                 r["median_ms"], r["avg_ms"], r["min_ms"], r["max_ms"],
                 r["rows_returned"], r["status"], r["error"]],
            )
        duck_conn2.execute("COMMIT")
    except Exception as e:
        try:
            duck_conn2.execute("ROLLBACK")
        except Exception:
            pass
        log.error("OBSERVABILITY CAPTURE FAILED (query metrics): %s", e)
        duck_conn2.close()
        return 1

    # Close write connection BEFORE opening read-only for Phase D
    duck_conn2.close()

    # Phase D: Export to Postgres star schema
    if not args.skip_pg:
        duck_conn_ro = duckdb.connect(WAREHOUSE, read_only=True)
        try:
            export_to_postgres(duck_conn_ro)
        finally:
            duck_conn_ro.close()

    log.info("─" * 60)
    log.info("observability capture OK -> %s", WAREHOUSE)
    log.info("  load_metrics:    %d rows", n_load)
    log.info("  storage_metrics: %d rows", n_storage)
    log.info("  query_metrics:   %d rows", len(n_query))
    return 0


if __name__ == "__main__":
    sys.exit(main())
