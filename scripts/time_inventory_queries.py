#!/usr/bin/env python3
"""
time_inventory_queries.py  -  Phase 2 analytical query layer + query-performance metrics.

Runs every inventory_queries/q*.sql against the DuckDB warehouse --runs times (default 3) and records, per run:
  query execution time (ms, time.perf_counter around execute + fetch), rows returned, success / error message.
Every query counts as one "active query"; failures count toward the query error rate.

Results go to:
  * Postgres table query_metrics_inventory (staging database), one row per query run
  * bi_exports/QueryMetricsInventory.csv, the full history, for the Power BI query-performance page
A summary (avg / min / max ms per query, error rate) is printed. Exit code 1 if any query failed.

usage (from the scripts folder):
  python time_inventory_queries.py --batch refresh1      # --batch only labels the run
"""
import argparse
import csv
import logging
import os
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
WAREHOUSE = os.getenv("WAREHOUSE_DB", str(HERE / "warehouse.duckdb"))
QUERY_DIR = Path(os.getenv("INVENTORY_QUERY_DIR", HERE / "inventory_queries"))
EXPORT_DIR = Path(os.getenv("BI_EXPORT_DIR", HERE.parent / "bi_exports"))
PG = dict(host=os.getenv("PGHOST", "localhost"), port=int(os.getenv("PGPORT", "5433")),
          user=os.getenv("PGUSER", "dwh_user"), password=os.getenv("PGPASSWORD", "dwh_pass"),
          dbname=os.getenv("PGDATABASE", "staging"))
COLS = ["run_id", "batch_label", "run_at", "query_name", "run_no", "engine", "duration_ms", "rows_returned",
        "status", "error"]
DDL = """CREATE TABLE IF NOT EXISTS query_metrics_inventory (
    run_id TEXT, batch_label TEXT, run_at TIMESTAMP, query_name TEXT, run_no INTEGER, engine TEXT,
    duration_ms NUMERIC(12,2), rows_returned BIGINT, status TEXT, error TEXT)"""
log = logging.getLogger("inventory_queries")


def run_queries(runs, batch):
    files = sorted(QUERY_DIR.glob("q*.sql"))
    if not files:
        raise SystemExit(f"no q*.sql files in {QUERY_DIR}")
    run_id, run_at = uuid.uuid4().hex[:12], datetime.now().replace(microsecond=0)
    results = []
    con = duckdb.connect(WAREHOUSE, read_only=True)
    try:
        for path in files:
            sql = path.read_text(encoding="utf-8")
            for i in range(1, runs + 1):
                t0 = time.perf_counter()
                try:
                    n = len(con.execute(sql).fetchall())
                    status, err = "success", ""
                except Exception as e:
                    n, status, err = 0, "error", str(e)[:500]
                ms = round((time.perf_counter() - t0) * 1000, 2)
                results.append([run_id, batch, run_at, path.stem, i, "duckdb", ms, n, status, err])
    finally:
        con.close()
    return results


def save(results):
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    out = EXPORT_DIR / "QueryMetricsInventory.csv"
    new = not out.exists()
    with open(out, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new:
            w.writerow(COLS)
        w.writerows(results)
    log.info("appended %d rows to %s", len(results), out)
    try:
        import psycopg2
        conn = psycopg2.connect(**PG)
        with conn, conn.cursor() as cur:
            cur.execute(DDL)
            cur.executemany(f"INSERT INTO query_metrics_inventory ({', '.join(COLS)}) VALUES "
                            f"({', '.join(['%s'] * len(COLS))})", results)
        conn.close()
        log.info("appended %d rows to Postgres query_metrics_inventory", len(results))
    except Exception as e:
        log.warning("Postgres not reachable, metrics kept in the CSV only: %s", e)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3, help="times each query is executed (default 3)")
    ap.add_argument("--batch", default="manual", help="label stored with the metrics, e.g. refresh1")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", stream=sys.stdout)
    results = run_queries(a.runs, a.batch)
    save(results)
    print(f"\n{'query':34s} {'avg ms':>9s} {'min ms':>9s} {'max ms':>9s} {'rows':>7s}  status")
    for q in dict.fromkeys(r[3] for r in results):
        rs = [r for r in results if r[3] == q]
        ms = [r[6] for r in rs]
        ok = all(r[8] == "success" for r in rs)
        print(f"{q:34s} {sum(ms) / len(ms):9.2f} {min(ms):9.2f} {max(ms):9.2f} {rs[-1][7]:7d}  "
              f"{'ok' if ok else 'ERROR: ' + next(r[9] for r in rs if r[8] == 'error')}")
    failed = sum(r[8] == "error" for r in results)
    print(f"\nqueries executed: {len(results)}   failed: {failed}   error rate: {100.0 * failed / len(results):.1f}%")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
