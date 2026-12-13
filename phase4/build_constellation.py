import argparse
from pathlib import Path
import duckdb


def build_constellation(db_path: str, export_dir: str, mode: str = "replace", batch_id: str = "initial") -> None:
    con = duckdb.connect(db_path)
    out_path = Path(export_dir)
    out_path.mkdir(parents=True, exist_ok=True)

    cte_sql = """
    WITH expiry_daily AS (
        SELECT
            DateKey,
            MedKey,
            WarehouseKey,
            COALESCE(SUM(Packs), 0) AS AtRiskPacks90d,
            COALESCE(SUM(AtRiskValueUSD), 0.0) AS AtRiskValueUSD90d,
            COALESCE(SUM(CASE WHEN ExpiryBucket = '0-30 Days' THEN AtRiskValueUSD ELSE 0.0 END), 0.0) AS ExpiringValue30dUSD
        FROM AggExpiryRisk
        GROUP BY DateKey, MedKey, WarehouseKey
    ),
    fefo_daily AS (
        SELECT
            DateKey,
            MedKey,
            WarehouseKey,
            COUNT(*) AS FEFOExceptionLots,
            COALESCE(SUM(DaysOutOfOrder), 0) AS TotalDaysOutOfOrder
        FROM AggFEFOExceptions
        GROUP BY DateKey, MedKey, WarehouseKey
    ),
    shipment_daily AS (
        SELECT
            COALESCE(ActualDeliveryDateKey, DispatchDateKey) AS DateKey,
            MedKey,
            WarehouseKey,
            COUNT(*) AS ShipmentLines,
            COALESCE(SUM(ShippedQuantityPacks), 0) AS ShippedPacks,
            COALESCE(SUM(ReceivedQuantityPacks), 0) AS ReceivedPacks,
            COALESCE(SUM(DamagedQuantityPacks), 0) AS ShipmentDamagedPacks,
            COALESCE(SUM(ShortQuantityPacks), 0) AS ShipmentShortPacks,
            COALESCE(SUM(FreightCostUSD), 0.0) AS FreightCostUSD,
            COALESCE(SUM(CASE WHEN TemperatureExcursionFlag = 1 THEN 1 ELSE 0 END), 0) AS ColdChainExcursionCount,
            COALESCE(SUM(CASE WHEN OTIFFlag = 1 THEN 1 ELSE 0 END), 0) AS OTIFSuccessCount
        FROM FactShipment
        WHERE COALESCE(ActualDeliveryDateKey, DispatchDateKey) IS NOT NULL
        GROUP BY 1, MedKey, WarehouseKey
    ),
    demand_daily AS (
        SELECT
            d.DateKey,
            d.MedKey,
            w.WarehouseKey,
            COALESCE(SUM(d.ForecastDemandPacks), 0) AS ForecastDemandPacks,
            COALESCE(SUM(d.RequestedQuantityPacks), 0) AS RequestedDemandPacks,
            COALESCE(SUM(d.ConsumedQuantityPacks), 0) AS ConsumedDemandPacks,
            COALESCE(SUM(d.UnfulfilledDemandPacks), 0) AS UnfulfilledDemandPacks
        FROM FactDemand d
        JOIN DimWarehouse w ON d.LocationKey = w.LocationKey
        GROUP BY d.DateKey, d.MedKey, w.WarehouseKey
    ),
    sales_daily AS (
        SELECT
            s.DateKey,
            s.MedKey,
            w.WarehouseKey,
            COUNT(*) AS SalesTransactions,
            COALESCE(SUM(s.QuantitySoldPacks), 0) AS SoldPacks,
            COALESCE(SUM(s.NetSalesAmountUSD), 0.0) AS NetSalesUSD,
            COALESCE(SUM(s.GrossMarginUSD), 0.0) AS GrossMarginUSD
        FROM FactSales s
        JOIN DimWarehouse w ON s.LocationKey = w.LocationKey
        GROUP BY s.DateKey, s.MedKey, w.WarehouseKey
    ),
    constellation_rows AS (
        SELECT
            CAST(? AS VARCHAR) AS BatchID,
            CURRENT_TIMESTAMP AS BuiltAtUTC,
            s.DateKey,
            d.FullDate,
            d.YearMonth,
            s.MedKey,
            m.InternalSKU,
            m.MedName,
            m.TherapeuticClass,
            m.ColdChainFlag,
            s.WarehouseKey,
            w.WarehouseID,
            w.WarehouseName,
            COALESCE(s.ClosingPacks, 0) AS ClosingPacks,
            COALESCE(s.AvailablePacks, 0) AS AvailablePacks,
            COALESCE(s.UsagePacks, 0) AS DailyUsagePacks,
            COALESCE(s.AvgDailyUsage30, 0.0) AS AvgDailyUsage30,
            COALESCE(s.DaysOfCover, 0.0) AS DaysOfCover,
            COALESCE(s.LeadTimeDays, 0) AS LeadTimeDays,
            COALESCE(s.StockStatus, 'Unknown') AS StockStatus,
            COALESCE(s.InventoryValueUSD, 0.0) AS InventoryValueUSD,
            COALESCE(e.AtRiskPacks90d, 0) AS AtRiskPacks90d,
            COALESCE(e.AtRiskValueUSD90d, 0.0) AS AtRiskValueUSD90d,
            COALESCE(e.ExpiringValue30dUSD, 0.0) AS ExpiringValue30dUSD,
            COALESCE(f.FEFOExceptionLots, 0) AS FEFOExceptionLots,
            COALESCE(sh.ShipmentLines, 0) AS ShipmentLines,
            COALESCE(sh.ColdChainExcursionCount, 0) AS ColdChainExcursionCount,
            COALESCE(sh.OTIFSuccessCount, 0) AS OTIFSuccessCount,
            COALESCE(sh.FreightCostUSD, 0.0) AS FreightCostUSD,
            COALESCE(dm.ForecastDemandPacks, 0) AS ForecastDemandPacks,
            COALESCE(dm.UnfulfilledDemandPacks, 0) AS UnfulfilledDemandPacks,
            COALESCE(sl.SoldPacks, 0) AS SoldPacks,
            COALESCE(sl.NetSalesUSD, 0.0) AS NetSalesUSD,
            COALESCE(sl.GrossMarginUSD, 0.0) AS GrossMarginUSD,
            CASE
                WHEN COALESCE(s.StockStatus, '') IN ('Stockout', 'Critical')
                     OR COALESCE(s.DaysOfCover, 999) <= COALESCE(s.LeadTimeDays, 0)
                    THEN 'REORDER_URGENT'
                WHEN COALESCE(e.ExpiringValue30dUSD, 0.0) > 0
                     OR COALESCE(f.FEFOExceptionLots, 0) > 0
                    THEN 'FEFO_EXPIRY_ACTION'
                WHEN COALESCE(sh.ColdChainExcursionCount, 0) > 0
                    THEN 'COLD_CHAIN_QUARANTINE_REVIEW'
                WHEN COALESCE(s.DaysOfCover, 0) > 90
                    THEN 'OVERSTOCK_MONITOR'
                ELSE 'HEALTHY'
            END AS RecommendedAction
        FROM AggStockStatusDaily s
        JOIN DimDate d ON s.DateKey = d.DateKey
        JOIN DimMedicine m ON s.MedKey = m.MedKey
        JOIN DimWarehouse w ON s.WarehouseKey = w.WarehouseKey
        LEFT JOIN expiry_daily e
            ON s.DateKey = e.DateKey AND s.MedKey = e.MedKey AND s.WarehouseKey = e.WarehouseKey
        LEFT JOIN fefo_daily f
            ON s.DateKey = f.DateKey AND s.MedKey = f.MedKey AND s.WarehouseKey = f.WarehouseKey
        LEFT JOIN shipment_daily sh
            ON s.DateKey = sh.DateKey AND s.MedKey = sh.MedKey AND s.WarehouseKey = sh.WarehouseKey
        LEFT JOIN demand_daily dm
            ON s.DateKey = dm.DateKey AND s.MedKey = dm.MedKey AND s.WarehouseKey = dm.WarehouseKey
        LEFT JOIN sales_daily sl
            ON s.DateKey = sl.DateKey AND s.MedKey = sl.MedKey AND s.WarehouseKey = sl.WarehouseKey
    )
    SELECT * FROM constellation_rows
    """

    con.execute("BEGIN TRANSACTION")
    try:
        table_exists = (
            con.execute(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'FactConstellationInventory'"
            ).fetchone()[0]
            > 0
        )

        if mode == "replace" or not table_exists:
            con.execute(f"CREATE OR REPLACE TABLE FactConstellationInventory AS {cte_sql}", [batch_id])
        else:
            con.execute(f"INSERT INTO FactConstellationInventory {cte_sql}", [batch_id])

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

    total_rows = con.execute("SELECT COUNT(*) FROM FactConstellationInventory").fetchone()[0]
    action_counts = con.execute(
        "SELECT RecommendedAction, COUNT(*) FROM FactConstellationInventory GROUP BY RecommendedAction ORDER BY COUNT(*) DESC"
    ).fetchall()
    con.close()

    print(f"Mode={mode}, BatchID={batch_id}, FactConstellationInventory rows={total_rows}")
    for action, cnt in action_counts:
        print(f"  {action}: {cnt}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build Phase 4 Fact Constellation in DuckDB.")
    parser.add_argument("--db", default="scripts/warehouse.duckdb", help="Path to DuckDB database")
    parser.add_argument("--export-dir", default="bi_exports", help="Directory for BI CSV exports")
    parser.add_argument("--mode", choices=["replace", "append"], default="replace", help="Load mode")
    parser.add_argument("--batch-id", default="initial", help="Batch identifier")
    args = parser.parse_args()
    build_constellation(args.db, args.export_dir, args.mode, args.batch_id)
