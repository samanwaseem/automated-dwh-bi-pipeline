-- Q5: Hourly thermal exposure trend
-- Dashboard 1: Cold Chain Excursion Monitoring
-- Grain: 1 row per date × hour

SELECT
    dd.FullDate,
    dt.HourOfDay,
    dd.DayName,
    ROUND(AVG(h.AvgTemperatureC), 2)        AS AvgTemp,
    MAX(h.MaxTemperatureC)                   AS MaxTemp,
    MIN(h.MinTemperatureC)                   AS MinTemp,
    ROUND(AVG(h.AvgHumidityPct), 2)         AS AvgHumidity,
    SUM(h.CalculatedTempBreachCount)         AS TempBreaches,
    SUM(h.CalculatedHumidBreachCount)        AS HumidBreaches,
    SUM(h.CalculatedExcursionCount)          AS TotalExcursions,
    SUM(h.ReadingCount)                      AS TotalReadings
FROM FactHourlyThermalExposure h
JOIN DimDate dd ON dd.DateKey = h.DateKey
JOIN DimTime dt ON dt.TimeKey = h.TimeKey
GROUP BY dd.FullDate, dt.HourOfDay, dd.DayName
ORDER BY dd.FullDate, dt.HourOfDay;
