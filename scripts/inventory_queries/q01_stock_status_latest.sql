-- Stockout vs Overstock monitor: medicine x warehouse pairs per stock status on the latest day
SELECT w.WarehouseName, s.StockStatus, COUNT(*) AS Pairs, SUM(s.AvailablePacks) AS AvailablePacks
FROM AggStockStatusDaily s
JOIN DimWarehouse w ON w.WarehouseKey = s.WarehouseKey
WHERE s.DateKey = (SELECT MAX(DateKey) FROM AggStockStatusDaily)
GROUP BY w.WarehouseName, s.StockStatus
ORDER BY w.WarehouseName, s.StockStatus;
