-- Month-end stock on hand and value per warehouse, computed from the raw snapshot fact (semi-additive: last day only)
WITH month_end AS (
    SELECT d.YearMonth, MAX(f.SnapshotDateKey) AS LastDayKey
    FROM FactInventorySnapshot f JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
    GROUP BY d.YearMonth)
SELECT me.YearMonth, w.WarehouseName, SUM(f.ClosingQuantityPacks) AS PacksOnHand,
       SUM(f.InventoryValueUSD) AS InventoryValueUSD, COUNT(*) AS Lots
FROM month_end me
JOIN FactInventorySnapshot f ON f.SnapshotDateKey = me.LastDayKey
JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
GROUP BY me.YearMonth, w.WarehouseName
ORDER BY me.YearMonth, w.WarehouseName;
