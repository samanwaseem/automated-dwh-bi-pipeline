-- Replenishment: carrier OTIF and transit vs. manufacturing lead time (multi-fact: FactShipment + FactProduction)
WITH prod AS (
    SELECT BatchKey, ManufacturingLeadTimeDays, DelayDays, YieldPct FROM FactProduction)
SELECT c.CarrierName, s.TransportMode, COUNT(*) AS ShipmentLines,
       ROUND(100.0 * AVG(s.OTIFFlag), 1) AS OTIFPct, ROUND(AVG(s.TransitDays), 1) AS AvgTransitDays,
       ROUND(AVG(p.ManufacturingLeadTimeDays), 1) AS AvgMfgLeadDays, ROUND(AVG(p.DelayDays), 1) AS AvgMfgDelayDays,
       SUM(s.ReceivedQuantityPacks) AS PacksReceived, SUM(s.FreightCostUSD) AS FreightCostUSD
FROM FactShipment s
JOIN DimCarrier c ON c.CarrierKey = s.CarrierKey
LEFT JOIN prod p ON p.BatchKey = s.BatchKey
GROUP BY c.CarrierName, s.TransportMode
ORDER BY OTIFPct DESC;
