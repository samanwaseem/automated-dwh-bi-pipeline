-- Top 20 lots expiring within 90 days by value, straight from the snapshot fact (no summary table)
SELECT f.WarehouseLotID, m.MedName, m.TherapeuticClass, w.WarehouseName, b.ProductionBatchID,
       f.DaysRemainingShelfLife, f.ClosingQuantityPacks, f.InventoryValueUSD
FROM FactInventorySnapshot f
JOIN DimMedicine m ON m.MedKey = f.MedKey
JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
JOIN DimBatch b ON b.BatchKey = f.BatchKey
WHERE f.SnapshotDateKey = (SELECT MAX(SnapshotDateKey) FROM FactInventorySnapshot)
  AND f.ClosingQuantityPacks > 0 AND f.DaysRemainingShelfLife BETWEEN 1 AND 90
ORDER BY f.InventoryValueUSD DESC
LIMIT 20;
