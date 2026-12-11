-- Q6: Device health summary
-- Dashboard 1: Cold Chain Excursion Monitoring
-- Grain: 1 row per device type × asset type

SELECT
    d.DeviceType,
    d.AssetType,
    COUNT(DISTINCT d.DeviceKey)              AS DeviceCount,
    COUNT(*)                                 AS TotalReadings,
    SUM(f.CalculatedTemperatureBreachFlag)   AS TempBreaches,
    SUM(f.CalculatedHumidityBreachFlag)      AS HumidBreaches,
    SUM(f.CriticalAlertCount)                AS CriticalAlerts,
    SUM(f.ValidReadingCount)                 AS ValidReadings,
    ROUND(100.0 * SUM(f.ValidReadingCount)
          / NULLIF(SUM(f.ReadingCount), 0), 2) AS ValidPct,
    ROUND(AVG(f.TemperatureC), 2)            AS AvgTemp,
    ROUND(AVG(f.BatteryLevelPct), 1)         AS AvgBatteryPct,
    ROUND(AVG(f.SignalStrengthDbm), 1)       AS AvgSignalDbm
FROM FactIoTTelemetry f
JOIN DimDevice d ON d.DeviceKey = f.DeviceKey
GROUP BY d.DeviceType, d.AssetType
ORDER BY TotalReadings DESC;
