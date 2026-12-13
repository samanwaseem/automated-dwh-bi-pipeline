#!/usr/bin/env python3
"""
build_inventory_metrics.py  -  Phase 2 metric layer: pre-aggregated summary tables in DuckDB.

Runs after build_inventory_mart.py. Rebuilds four summary tables from FactInventorySnapshot every run
(DuckDB has no materialized views, so these tables play that role and keep dashboard queries sub-second):

  AggStockStatusDaily   1 row per day x medicine x warehouse (every day from the pair's first stock day,
                        so days with no stock at all still show up as Stockout)
                        AvgDailyUsage30 = trailing 30-day average of (Shipped + TransferOut) packs
                        DaysOfCover     = AvailablePacks / AvgDailyUsage30
                        LeadTimeDays    = avg ManufacturingLeadTimeDays (FactProduction) + avg TransitDays (FactShipment)
                        StockStatus     = Stockout   : AvailablePacks = 0 and AvgDailyUsage30 > 0
                                          High risk  : DaysOfCover < LeadTimeDays
                                          Overstock  : DaysOfCover > 90, or stock on hand with no usage in 30 days
                                          Healthy    : everything else with stock
                                          No activity: no stock and no usage
  AggExpiryRisk         1 row per day x medicine x warehouse x expiry bucket (lots with stock only)
                        bucket from DaysRemainingShelfLife: Expired (<=0), 0-30, 31-60, 61-90, 91-180, >180 days
                        AtRiskValueUSD = SUM(ClosingQuantityPacks x UnitCostUSD)
  AggFEFOMonthly        1 row per month x warehouse
                        FEFOCompliancePct = compliant shipping lot-days / all shipping lot-days x 100
                        A shipping lot-day is NOT compliant when the same warehouse still held another lot of the
                        same medicine that expires earlier, was not quarantined and still had stock that evening.
                        SourceFEFOPct = share of all lot-days the source file flagged FEFOComplianceFlag = 'Y'
  AggFEFOExceptions     1 row per non-compliant shipping lot-day (for the "which lots broke FEFO" table)

Medicines are grouped by their CURRENT DimMedicine version (MedKey of IsCurrent), so a price change (SCD2)
does not split one medicine into two lines on a chart.

usage (from the scripts folder):  python build_inventory_metrics.py
"""

import logging
import os
import sys
import time
from pathlib import Path

import duckdb

WAREHOUSE = os.getenv("WAREHOUSE_DB", str(Path(__file__).resolve().parent / "warehouse.duckdb"))
OVERSTOCK_DAYS = 90
DEFAULT_LEAD_TIME = 30
log = logging.getLogger("inventory_metrics")

SQL = {
    "_medcur": """
        CREATE OR REPLACE TEMP TABLE _medcur AS
        SELECT d.MedKey, c.MedKey AS CurMedKey
        FROM DimMedicine d JOIN DimMedicine c ON c.GTIN14 = d.GTIN14 AND c.IsCurrent""",

    "_snap": """
        CREATE OR REPLACE TEMP TABLE _snap AS
        SELECT f.*, m.CurMedKey, dd.FullDate, p.InventoryStatus
        FROM FactInventorySnapshot f
        JOIN _medcur m USING (MedKey)
        JOIN DimDate dd ON dd.DateKey = f.SnapshotDateKey
        JOIN DimInventoryProfile p USING (InventoryProfileKey)""",

    "AggStockStatusDaily": f"""
        CREATE OR REPLACE TABLE AggStockStatusDaily AS
        WITH daily AS (
            SELECT FullDate, CurMedKey AS MedKey, WarehouseKey,
                   SUM(AvailableQuantityPacks) AS AvailablePacks, SUM(ClosingQuantityPacks) AS ClosingPacks,
                   SUM(COALESCE(ShippedQuantityPacks, 0) + COALESCE(TransferOutQuantityPacks, 0)) AS UsagePacks,
                   SUM(InventoryValueUSD) AS InventoryValueUSD, COUNT(*) AS LotCount,
                   MAX(StockoutFlag) AS SourceStockoutFlag
            FROM _snap GROUP BY 1, 2, 3),
        span AS (SELECT MedKey, WarehouseKey, MIN(FullDate) AS FirstDate FROM daily GROUP BY 1, 2),
        lastday AS (SELECT MAX(FullDate) AS LastDate FROM daily),
        grid AS (
            SELECT s.MedKey, s.WarehouseKey, CAST(g.d AS DATE) AS FullDate
            FROM span s, lastday l,
                 LATERAL (SELECT unnest(generate_series(CAST(s.FirstDate AS TIMESTAMP), CAST(l.LastDate AS TIMESTAMP),
                                                        INTERVAL 1 DAY)) AS d) g),
        dense AS (
            SELECT g.FullDate, g.MedKey, g.WarehouseKey,
                   COALESCE(d.AvailablePacks, 0) AS AvailablePacks, COALESCE(d.ClosingPacks, 0) AS ClosingPacks,
                   COALESCE(d.UsagePacks, 0) AS UsagePacks, COALESCE(d.InventoryValueUSD, 0) AS InventoryValueUSD,
                   COALESCE(d.LotCount, 0) AS LotCount, COALESCE(d.SourceStockoutFlag, 0) AS SourceStockoutFlag
            FROM grid g LEFT JOIN daily d USING (FullDate, MedKey, WarehouseKey)),
        lead AS (
            SELECT m.CurMedKey AS MedKey,
                   AVG(p.ManufacturingLeadTimeDays) AS MfgLead,
                   (SELECT AVG(s.TransitDays) FROM FactShipment s JOIN _medcur ms USING (MedKey)
                    WHERE ms.CurMedKey = m.CurMedKey) AS TransitLead
            FROM FactProduction p JOIN _medcur m USING (MedKey) GROUP BY 1),
        usage AS (
            SELECT *, SUM(UsagePacks) OVER (PARTITION BY MedKey, WarehouseKey ORDER BY FullDate
                                            RANGE BETWEEN INTERVAL 29 DAYS PRECEDING AND CURRENT ROW) / 30.0
                      AS AvgDailyUsage30
            FROM dense)
        SELECT CAST(strftime(u.FullDate, '%Y%m%d') AS INTEGER) AS DateKey, u.MedKey, u.WarehouseKey,
               u.AvailablePacks, u.ClosingPacks, u.UsagePacks, CAST(u.InventoryValueUSD AS DECIMAL(16,2)) AS InventoryValueUSD,
               u.LotCount, u.SourceStockoutFlag,
               CAST(u.AvgDailyUsage30 AS DECIMAL(12,2)) AS AvgDailyUsage30,
               CAST(CASE WHEN u.AvgDailyUsage30 > 0 THEN u.AvailablePacks / u.AvgDailyUsage30 END AS DECIMAL(12,1))
                   AS DaysOfCover,
               CAST(ROUND(COALESCE(l.MfgLead, 0) + COALESCE(l.TransitLead, 0)) AS INTEGER) AS LeadTimeDays,
               CASE
                   WHEN u.AvailablePacks = 0 AND u.AvgDailyUsage30 > 0 THEN 'Stockout'
                   WHEN u.AvailablePacks = 0 THEN 'No activity'
                   WHEN u.AvgDailyUsage30 = 0 THEN 'Overstock'
                   WHEN u.AvailablePacks / u.AvgDailyUsage30
                        < COALESCE(NULLIF(ROUND(COALESCE(l.MfgLead, 0) + COALESCE(l.TransitLead, 0)), 0), {DEFAULT_LEAD_TIME})
                        THEN 'High risk'
                   WHEN u.AvailablePacks / u.AvgDailyUsage30 > {OVERSTOCK_DAYS} THEN 'Overstock'
                   ELSE 'Healthy'
               END AS StockStatus
        FROM usage u LEFT JOIN lead l USING (MedKey)
        ORDER BY DateKey, WarehouseKey, MedKey""",

    "AggExpiryRisk": """
        CREATE OR REPLACE TABLE AggExpiryRisk AS
        WITH b AS (
            SELECT SnapshotDateKey AS DateKey, CurMedKey AS MedKey, WarehouseKey, ClosingQuantityPacks,
                   InventoryValueUSD,
                   CASE WHEN DaysRemainingShelfLife <= 0 THEN 'Expired'
                        WHEN DaysRemainingShelfLife <= 30 THEN '0-30 days'
                        WHEN DaysRemainingShelfLife <= 60 THEN '31-60 days'
                        WHEN DaysRemainingShelfLife <= 90 THEN '61-90 days'
                        WHEN DaysRemainingShelfLife <= 180 THEN '91-180 days'
                        ELSE '>180 days' END AS ExpiryBucket,
                   CASE WHEN DaysRemainingShelfLife <= 0 THEN 0 WHEN DaysRemainingShelfLife <= 30 THEN 1
                        WHEN DaysRemainingShelfLife <= 60 THEN 2 WHEN DaysRemainingShelfLife <= 90 THEN 3
                        WHEN DaysRemainingShelfLife <= 180 THEN 4 ELSE 5 END AS BucketOrder
            FROM _snap WHERE ClosingQuantityPacks > 0)
        SELECT DateKey, MedKey, WarehouseKey, ExpiryBucket, BucketOrder,
               CASE WHEN BucketOrder BETWEEN 1 AND 3 THEN 1 ELSE 0 END AS IsAtRisk90,
               COUNT(*) AS LotCount, SUM(ClosingQuantityPacks) AS Packs,
               CAST(SUM(InventoryValueUSD) AS DECIMAL(16,2)) AS AtRiskValueUSD
        FROM b GROUP BY DateKey, MedKey, WarehouseKey, ExpiryBucket, BucketOrder
        ORDER BY DateKey, WarehouseKey, MedKey, BucketOrder""",

    "AggFEFOExceptions": """
        CREATE OR REPLACE TABLE AggFEFOExceptions AS
        SELECT s.SnapshotDateKey AS DateKey, s.WarehouseKey, s.CurMedKey AS MedKey, s.WarehouseLotID,
               s.ExpiryDateKey AS ShippedLotExpiryDateKey, s.ShippedQuantityPacks,
               MIN(e.ExpiryDateKey) AS EarliestAvailableExpiryDateKey,
               CAST(date_diff('day', strptime(CAST(MIN(e.ExpiryDateKey) AS VARCHAR), '%Y%m%d'),
                                     strptime(CAST(s.ExpiryDateKey AS VARCHAR), '%Y%m%d')) AS INTEGER) AS DaysOutOfOrder,
               s.FEFOCompliantFlag AS SourceFEFOFlag
        FROM _snap s
        JOIN _snap e ON e.SnapshotDateKey = s.SnapshotDateKey AND e.WarehouseKey = s.WarehouseKey
                    AND e.CurMedKey = s.CurMedKey AND e.ExpiryDateKey < s.ExpiryDateKey
                    AND e.ClosingQuantityPacks > 0 AND e.InventoryStatus NOT IN ('Quarantined', 'Expired')
        WHERE s.ShippedQuantityPacks > 0
        GROUP BY s.SnapshotDateKey, s.WarehouseKey, s.CurMedKey, s.WarehouseLotID, s.ExpiryDateKey,
                 s.ShippedQuantityPacks, s.FEFOCompliantFlag
        ORDER BY 1, 2""",

    "AggFEFOMonthly": """
        CREATE OR REPLACE TABLE AggFEFOMonthly AS
        WITH all_rows AS (
            SELECT CAST(strftime(FullDate, '%Y%m') || '01' AS INTEGER) AS MonthDateKey, WarehouseKey,
                   COUNT(*) AS LotDays, SUM(FEFOCompliantFlag) AS SourceCompliantLotDays,
                   SUM(CASE WHEN ShippedQuantityPacks > 0 THEN 1 ELSE 0 END) AS ShippingLotDays
            FROM _snap GROUP BY 1, 2),
        exc AS (
            SELECT CAST(CAST(DateKey / 100 AS INTEGER) || '01' AS INTEGER) AS MonthDateKey, WarehouseKey,
                   COUNT(*) AS NonCompliantShippingLotDays
            FROM AggFEFOExceptions GROUP BY 1, 2)
        SELECT a.MonthDateKey, a.WarehouseKey, a.LotDays, a.ShippingLotDays,
               COALESCE(e.NonCompliantShippingLotDays, 0) AS NonCompliantShippingLotDays,
               CAST(CASE WHEN a.ShippingLotDays > 0
                         THEN 100.0 * (a.ShippingLotDays - COALESCE(e.NonCompliantShippingLotDays, 0)) / a.ShippingLotDays
                    END AS DECIMAL(5,2)) AS FEFOCompliancePct,
               CAST(100.0 * a.SourceCompliantLotDays / a.LotDays AS DECIMAL(5,2)) AS SourceFEFOPct
        FROM all_rows a LEFT JOIN exc e USING (MonthDateKey, WarehouseKey)
        ORDER BY MonthDateKey, WarehouseKey""",
}
OUTPUTS = ["AggStockStatusDaily", "AggExpiryRisk", "AggFEFOExceptions", "AggFEFOMonthly"]


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", stream=sys.stdout)
    con = duckdb.connect(WAREHOUSE)
    try:
        have = {r[0].lower() for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}
        if "factinventorysnapshot" not in have:
            log.error("FactInventorySnapshot not found in %s. Run build_inventory_mart.py first.", WAREHOUSE)
            return 1
        con.execute("BEGIN")
        for name, sql in SQL.items():
            t0 = time.time()
            con.execute(sql)
            if name in OUTPUTS:
                n = con.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
                log.info("%-22s %9s rows  (%.2fs)", name, f"{n:,}", time.time() - t0)
        # sanity: every snapshot lot-day with stock is in exactly one expiry bucket
        a = con.execute("SELECT COALESCE(SUM(Packs), 0) FROM AggExpiryRisk").fetchone()[0]
        b = con.execute("SELECT COALESCE(SUM(ClosingQuantityPacks), 0) FROM FactInventorySnapshot "
                        "WHERE ClosingQuantityPacks > 0").fetchone()[0]
        if a != b:
            raise RuntimeError(f"AggExpiryRisk packs {a:,} <> FactInventorySnapshot packs {b:,}")
        con.execute("COMMIT")
    except Exception as e:
        try:
            con.execute("ROLLBACK")
        except Exception:
            pass
        log.error("METRICS FAILED, warehouse left unchanged: %s", e)
        return 1
    finally:
        con.close()
    log.info("inventory metrics OK -> %s", WAREHOUSE)
    return 0


if __name__ == "__main__":
    sys.exit(main())
