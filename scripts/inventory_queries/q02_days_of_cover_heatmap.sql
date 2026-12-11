-- Days-of-cover heat table: medicine x warehouse on the latest day, cold-chain items first
SELECT m.MedName, m.ColdChainFlag, w.WarehouseName, s.DaysOfCover, s.LeadTimeDays, s.StockStatus
FROM AggStockStatusDaily s
JOIN DimMedicine m ON m.MedKey = s.MedKey
JOIN DimWarehouse w ON w.WarehouseKey = s.WarehouseKey
WHERE s.DateKey = (SELECT MAX(DateKey) FROM AggStockStatusDaily) AND s.StockStatus <> 'No activity'
ORDER BY m.ColdChainFlag DESC, s.DaysOfCover NULLS FIRST;
