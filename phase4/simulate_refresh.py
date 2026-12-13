import argparse
from pathlib import Path
import duckdb


def run_batch_refresh(
    db_path: str,
    export_dir: str,
    batch_id: str,
    rows_per_batch: int = 250,
    seed: int = 42,
    reset_batch: bool = False,
) -> None:
    con = duckdb.connect(db_path)
    out_path = Path(export_dir)
    out_path.mkdir(parents=True, exist_ok=True)

    con.execute("""
        CREATE TABLE IF NOT EXISTS ConstellationBatchLog (
            BatchID VARCHAR PRIMARY KEY,
            ExecutedAtUTC TIMESTAMP,
            RowsAppended BIGINT,
            TotalConstellationRows BIGINT,
            SeedValue INTEGER
        )
    """)

    if reset_batch:
        con.execute("BEGIN TRANSACTION")
        try:
            con.execute("DELETE FROM FactConstellationInventory WHERE BatchID = ?", [batch_id])
            con.execute("DELETE FROM ConstellationBatchLog WHERE BatchID = ?", [batch_id])
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise

    already_ran = (
        con.execute(
            "SELECT COUNT(*) FROM ConstellationBatchLog WHERE BatchID = ?",
            [batch_id],
        ).fetchone()[0]
        > 0
    )
    if already_ran:
        con.close()
        raise ValueError(f"BatchID '{batch_id}' already exists in ConstellationBatchLog. Pass --reset to re-run.")

    offset_multiplier = 1 if batch_id == "refresh1" else 2 if batch_id == "refresh2" else 3
    excursion_boost = 1 if batch_id == "refresh1" else 2

    sim_sql = f"""
    WITH sampled_base AS (
        SELECT
            CAST(? AS VARCHAR) AS BatchID,
            CURRENT_TIMESTAMP AS BuiltAtUTC,
            20260300 + ({offset_multiplier} * 10) + ((ROW_NUMBER() OVER (ORDER BY hash(DateKey, MedKey, WarehouseKey, {seed})) - 1) % 7) + 1 AS DateKey,
            CAST('2026-03-' || LPAD(CAST((({offset_multiplier} * 10) + ((ROW_NUMBER() OVER (ORDER BY hash(DateKey, MedKey, WarehouseKey, {seed})) - 1) % 7) + 1) AS VARCHAR), 2, '0') AS DATE) AS FullDate,
            '2026-03' AS YearMonth,
            MedKey,
            InternalSKU,
            MedName,
            TherapeuticClass,
            ColdChainFlag,
            WarehouseKey,
            WarehouseID,
            WarehouseName,
            CAST(GREATEST(0, ClosingPacks * 0.85) AS BIGINT) AS ClosingPacks,
            CAST(GREATEST(0, AvailablePacks * 0.85) AS BIGINT) AS AvailablePacks,
            CAST(GREATEST(1, DailyUsagePacks * 1.15) AS BIGINT) AS DailyUsagePacks,
            ROUND(AvgDailyUsage30 * 1.10, 2) AS AvgDailyUsage30,
            ROUND(DaysOfCover * 0.80, 1) AS DaysOfCover,
            LeadTimeDays,
            CASE
                WHEN (ROW_NUMBER() OVER (ORDER BY hash(DateKey, MedKey, WarehouseKey, {seed}))) % 5 = 0 THEN 'Critical'
                ELSE StockStatus
            END AS StockStatus,
            ROUND(InventoryValueUSD * 0.85, 2) AS InventoryValueUSD,
            AtRiskPacks90d,
            AtRiskValueUSD90d,
            ExpiringValue30dUSD,
            FEFOExceptionLots,
            ShipmentLines + 1 AS ShipmentLines,
            CASE
                WHEN ColdChainFlag = 'Y' AND ((ROW_NUMBER() OVER (ORDER BY hash(DateKey, MedKey, WarehouseKey, {seed}))) % 3 = 0)
                    THEN {excursion_boost}
                ELSE ColdChainExcursionCount
            END AS ColdChainExcursionCount,
            OTIFSuccessCount,
            ROUND(FreightCostUSD * 1.05, 2) AS FreightCostUSD,
            CAST(ForecastDemandPacks * 1.12 AS BIGINT) AS ForecastDemandPacks,
            UnfulfilledDemandPacks + CASE WHEN ((ROW_NUMBER() OVER (ORDER BY hash(DateKey, MedKey, WarehouseKey, {seed}))) % 6 = 0) THEN 25 ELSE 0 END AS UnfulfilledDemandPacks,
            CAST(SoldPacks * 1.10 AS BIGINT) AS SoldPacks,
            ROUND(NetSalesUSD * 1.10, 2) AS NetSalesUSD,
            ROUND(GrossMarginUSD * 1.10, 2) AS GrossMarginUSD
        FROM FactConstellationInventory
        WHERE BatchID = 'initial'
        ORDER BY hash(DateKey, MedKey, WarehouseKey, {seed + offset_multiplier})
        LIMIT {int(rows_per_batch)}
    )
    SELECT
        BatchID,
        BuiltAtUTC,
        DateKey,
        FullDate,
        YearMonth,
        MedKey,
        InternalSKU,
        MedName,
        TherapeuticClass,
        ColdChainFlag,
        WarehouseKey,
        WarehouseID,
        WarehouseName,
        ClosingPacks,
        AvailablePacks,
        DailyUsagePacks,
        AvgDailyUsage30,
        DaysOfCover,
        LeadTimeDays,
        StockStatus,
        InventoryValueUSD,
        AtRiskPacks90d,
        AtRiskValueUSD90d,
        ExpiringValue30dUSD,
        FEFOExceptionLots,
        ShipmentLines,
        ColdChainExcursionCount,
        OTIFSuccessCount,
        FreightCostUSD,
        ForecastDemandPacks,
        UnfulfilledDemandPacks,
        SoldPacks,
        NetSalesUSD,
        GrossMarginUSD,
        CASE
            WHEN StockStatus IN ('Stockout', 'Critical')
                 OR DaysOfCover <= LeadTimeDays
                THEN 'REORDER_URGENT'
            WHEN ExpiringValue30dUSD > 0
                 OR FEFOExceptionLots > 0
                THEN 'FEFO_EXPIRY_ACTION'
            WHEN ColdChainExcursionCount > 0
                THEN 'COLD_CHAIN_QUARANTINE_REVIEW'
            WHEN DaysOfCover > 90
                THEN 'OVERSTOCK_MONITOR'
            ELSE 'HEALTHY'
        END AS RecommendedAction
    FROM sampled_base
    """

    con.execute("BEGIN TRANSACTION")
    try:
        con.execute(f"INSERT INTO FactConstellationInventory {sim_sql}", [batch_id])
        con.execute("""
            CREATE OR REPLACE TABLE ConstellationActionSummary AS
            SELECT
                BatchID,
                RecommendedAction,
                ColdChainFlag,
                COUNT(*) AS RecordCount,
                COALESCE(SUM(InventoryValueUSD), 0.0) AS TotalInventoryValueUSD,
                COALESCE(SUM(AtRiskValueUSD90d), 0.0) AS TotalAtRiskValue90dUSD,
                COALESCE(SUM(ColdChainExcursionCount), 0) AS TotalColdChainExcursions,
                COALESCE(SUM(UnfulfilledDemandPacks), 0) AS TotalUnfulfilledDemandPacks
            FROM FactConstellationInventory
            GROUP BY BatchID, RecommendedAction, ColdChainFlag
        """)
        total_rows = con.execute("SELECT COUNT(*) FROM FactConstellationInventory").fetchone()[0]
        con.execute(
            "INSERT INTO ConstellationBatchLog VALUES (?, CURRENT_TIMESTAMP, ?, ?, ?)",
            [batch_id, int(rows_per_batch), int(total_rows), int(seed)],
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise

    con.execute(
        f"COPY FactConstellationInventory TO '{(out_path / 'FactConstellationInventory.csv').as_posix()}' (HEADER, DELIMITER ',')"
    )
    con.execute(
        f"COPY ConstellationActionSummary TO '{(out_path / 'ConstellationActionSummary.csv').as_posix()}' (HEADER, DELIMITER ',')"
    )
    con.execute(
        f"COPY ConstellationBatchLog TO '{(out_path / 'ConstellationBatchLog.csv').as_posix()}' (HEADER, DELIMITER ',')"
    )
    con.close()

    print(f"Appended BatchID={batch_id} (+{rows_per_batch} rows) -> Total rows={total_rows}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Simulate incremental refresh batches for Phase 4 constellation.")
    parser.add_argument("--db", default="scripts/warehouse.duckdb", help="Path to DuckDB database")
    parser.add_argument("--export-dir", default="bi_exports", help="Directory for BI CSV exports")
    parser.add_argument("--batch-id", required=True, help="Refresh batch ID (e.g., refresh1, refresh2)")
    parser.add_argument("--rows", type=int, default=250, help="Number of simulated rows to append")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic simulation seed")
    parser.add_argument("--reset", action="store_true", help="Delete existing rows for this batch_id before appending")
    args = parser.parse_args()
    run_batch_refresh(args.db, args.export_dir, args.batch_id, args.rows, args.seed, args.reset)
