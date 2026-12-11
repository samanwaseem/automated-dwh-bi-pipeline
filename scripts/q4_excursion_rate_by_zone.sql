-- Q4: Excursion rate by storage zone and warehouse
-- Dashboard 1: Cold Chain Excursion Monitoring
-- Grain: 1 row per zone × warehouse (current SCD2 versions only)

SELECT
    dz.StorageZoneID,
    dz.StorageCondition,
    dw.WarehouseName,
    COUNT(*)                                                AS TotalReadings,
    SUM(f.CalculatedTemperatureBreachFlag)                  AS TempBreaches,
    SUM(f.CalculatedHumidityBreachFlag)                     AS HumidBreaches,
    SUM(CASE WHEN f.CalculatedTemperatureBreachFlag = 1
              OR  f.CalculatedHumidityBreachFlag = 1
         THEN 1 ELSE 0 END)                                AS TotalExcursions,
    ROUND(100.0 * SUM(CASE WHEN f.CalculatedTemperatureBreachFlag = 1
                            OR  f.CalculatedHumidityBreachFlag = 1
                       THEN 1 ELSE 0 END)
          / COUNT(*), 2)                                    AS ExcursionRatePct,
    SUM(f.CriticalAlertCount)                               AS CriticalAlerts,
    SUM(f.ValidReadingCount)                                AS ValidReadings,
    ROUND(100.0 * SUM(f.ValidReadingCount)
          / NULLIF(SUM(f.ReadingCount), 0), 2)              AS ValidReadingPct,
    SUM(f.BreachDiscrepancyFlag)                            AS DiscrepancyCount
FROM FactIoTTelemetry f
JOIN DimStorageZone dz ON dz.StorageZoneKey = f.StorageZoneKey
JOIN DimWarehouse   dw ON dw.WarehouseKey   = f.WarehouseKey
WHERE dz.IsCurrent = TRUE
GROUP BY dz.StorageZoneID, dz.StorageCondition, dw.WarehouseName
ORDER BY ExcursionRatePct DESC;
