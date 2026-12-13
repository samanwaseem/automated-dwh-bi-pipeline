import argparse
import time
from pathlib import Path
import duckdb


def record_observability(
    db_path: str,
    export_dir: str,
    batch_id: str,
    duration_sec: float,
    min_expected_rows: int = 1,
) -> None:
    con = duckdb.connect(db_path)
    out_path = Path(export_dir)
    out_path.mkdir(parents=True, exist_ok=True)

    t0 = time.time()
    total_rows = con.execute("SELECT COUNT(*) FROM FactConstellationInventory").fetchone()[0]
    batch_rows = con.execute(
        "SELECT COUNT(*) FROM FactConstellationInventory WHERE BatchID = ?",
        [batch_id],
    ).fetchone()[0]
    urgent_reorders = con.execute(
        "SELECT COUNT(*) FROM FactConstellationInventory WHERE BatchID = ? AND RecommendedAction = 'REORDER_URGENT'",
        [batch_id],
    ).fetchone()[0]
    cold_chain_reviews = con.execute(
        "SELECT COUNT(*) FROM FactConstellationInventory WHERE BatchID = ? AND RecommendedAction = 'COLD_CHAIN_QUARANTINE_REVIEW'",
        [batch_id],
    ).fetchone()[0]
    query_ms = round((time.time() - t0) * 1000.0, 2)

    db_size_mb = round(Path(db_path).stat().st_size / (1024 * 1024), 2) if Path(db_path).exists() else 0.0
    sla_status = "PASS" if (batch_rows >= min_expected_rows and total_rows > 0) else "FAIL"

    con.execute("""
        CREATE TABLE IF NOT EXISTS ConstellationObservability (
            BatchID VARCHAR,
            CheckedAtUTC TIMESTAMP,
            BatchRows BIGINT,
            TotalConstellationRows BIGINT,
            UrgentReorderCount BIGINT,
            ColdChainReviewCount BIGINT,
            DbSizeMB DOUBLE,
            StepDurationSec DOUBLE,
            CheckQueryMs DOUBLE,
            SLAStatus VARCHAR
        )
    """)
    con.execute(
        "INSERT INTO ConstellationObservability VALUES (?, CURRENT_TIMESTAMP, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            batch_id,
            int(batch_rows),
            int(total_rows),
            int(urgent_reorders),
            int(cold_chain_reviews),
            float(db_size_mb),
            round(float(duration_sec), 3),
            float(query_ms),
            sla_status,
        ],
    )
    con.execute(
        f"COPY ConstellationObservability TO '{(out_path / 'ConstellationObservability.csv').as_posix()}' (HEADER, DELIMITER ',')"
    )
    con.close()

    print(
        f"Observability [{batch_id}]: batch_rows={batch_rows}, total_rows={total_rows}, "
        f"urgent_reorders={urgent_reorders}, cold_chain_reviews={cold_chain_reviews}, "
        f"db_size_mb={db_size_mb}, sla={sla_status}"
    )
    if sla_status != "PASS":
        raise RuntimeError(f"SLA check failed for batch_id={batch_id}: batch_rows={batch_rows}, total_rows={total_rows}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Record Phase 4 constellation observability and SLA status.")
    parser.add_argument("--db", default="scripts/warehouse.duckdb", help="Path to DuckDB database")
    parser.add_argument("--export-dir", default="bi_exports", help="Directory for BI CSV exports")
    parser.add_argument("--batch-id", default="initial", help="Batch identifier")
    parser.add_argument("--duration-sec", type=float, default=0.0, help="Upstream step duration in seconds")
    parser.add_argument("--min-rows", type=int, default=1, help="Minimum expected rows for this batch")
    args = parser.parse_args()
    record_observability(args.db, args.export_dir, args.batch_id, args.duration_sec, args.min_rows)
