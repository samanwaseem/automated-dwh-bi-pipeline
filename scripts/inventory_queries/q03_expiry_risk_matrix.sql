-- Near-expiry risk matrix: expiry bucket x warehouse, packs and value on the latest day
SELECT e.ExpiryBucket, w.WarehouseName, SUM(e.Packs) AS Packs, SUM(e.AtRiskValueUSD) AS ValueUSD
FROM AggExpiryRisk e
JOIN DimWarehouse w ON w.WarehouseKey = e.WarehouseKey
WHERE e.DateKey = (SELECT MAX(DateKey) FROM AggExpiryRisk)
GROUP BY e.ExpiryBucket, e.BucketOrder, w.WarehouseName
ORDER BY e.BucketOrder, w.WarehouseName;
