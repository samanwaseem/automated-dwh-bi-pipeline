-- FEFO compliance % per warehouse per month (recomputed rule vs. source flag)
SELECT d.YearMonth, w.WarehouseName, f.ShippingLotDays, f.NonCompliantShippingLotDays,
       f.FEFOCompliancePct, f.SourceFEFOPct
FROM AggFEFOMonthly f
JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
JOIN DimDate d ON d.DateKey = f.MonthDateKey
ORDER BY d.YearMonth, w.WarehouseName;
