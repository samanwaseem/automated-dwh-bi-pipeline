# Data Dictionary

**Project:** Pharma Cold Chain DWH & BI  
**Architecture:** CSV files -> PostgreSQL 16 (staging) -> DuckDB (star schema in `warehouse.duckdb`)  
**Orchestration:** Apache Airflow (`pharma_coldchain_pipeline`)  
**Refresh Batches:** `initial`, `refresh1`, `refresh2`

---

## 1. Oversampling & Incremental Refresh Strategy (`refresh1` & `refresh2`)

Two synthetic monthly refresh batches (`data/refresh1/` and `data/refresh2/`) were created to test incremental loading, data quality checks (`validate_coldchain_staging`), and deduplicated star schema updates (`build_coldchain_mart`):

- **shifted dates:** `EventTimestampUTC` and `IngestionTimestampUTC` were moved forward into the next months (January 2026 for refresh1, February 2026 for refresh2).
- **unique keys:** `SensorReadingID` values were given new offset ids so new batches append cleanly without clashing with old rows, while still matching existing `DeviceID`, `StorageZoneID`, and `WarehouseID` records.
- **realistic numbers:** temperature, humidity, shock, battery, and signal readings were varied slightly with seasonal drift, while keeping all breach flag logic consistent (`TemperatureBreachFlag`, `HumidityBreachFlag`, `ThresholdBreachFlag`).

---

## 2. Source & Staging Layer (CSV to PostgreSQL)

### 2.1 `07_iot_streaming_data.csv` (IoT sensor telemetry, 30 columns)
*grain: one row per sensor reading.*

| Column | Type | Description |
| :--- | :--- | :--- |
| `SensorReadingID` | `VARCHAR` | unique id for each sensor reading (primary key) |
| `DeviceID` | `VARCHAR` | unique id for the iot sensor device |
| `DeviceType` | `VARCHAR` | type of sensor (temperature-humidity, gps-tracker, shock-vibration, multi-sensor) |
| `AssetType` | `VARCHAR` | what the device is monitoring (warehousezone, shipment, vehicle) |
| `SourceStream` | `VARCHAR` | which iot gateway or message broker sent the data |
| `EventTimestampUTC` | `TIMESTAMP` | exact utc date and time when the sensor took the reading |
| `IngestionTimestampUTC` | `TIMESTAMP` | when the reading was received by the system |
| `EventSequenceNumber` | `BIGINT` | sequence number from the device (detects missing or out-of-order readings) |
| `WarehouseID` | `VARCHAR` | id of the warehouse (links to `04_warehouse_data`) |
| `StorageZoneID` | `VARCHAR` | id of the storage zone within the warehouse |
| `ShipmentID` | `VARCHAR` | shipment being tracked (null for warehouse readings) |
| `SSCC18` | `VARCHAR` | 18-digit serial shipping container code (gs1 standard) |
| `StorageCondition` | `VARCHAR` | storage label (cold storage, ambient, frozen, etc.) |
| `StorageMinTempC` | `NUMERIC` | minimum allowed temperature for this zone (celsius) |
| `StorageMaxTempC` | `NUMERIC` | maximum allowed temperature for this zone (celsius) |
| `MaxHumidityPct` | `NUMERIC` | maximum allowed relative humidity (%) |
| `TemperatureC` | `NUMERIC` | actual temperature reading (celsius) |
| `RelativeHumidityPct` | `NUMERIC` | actual humidity reading (%) |
| `ShockG` | `NUMERIC` | shock or vibration measurement in g-force |
| `BatteryLevelPct` | `NUMERIC` | device battery level (%) |
| `SignalStrengthDbm` | `INTEGER` | wireless signal strength (dbm, negative values) |
| `Latitude` | `NUMERIC` | gps latitude of the reading |
| `Longitude` | `NUMERIC` | gps longitude of the reading |
| `TemperatureBreachFlag` | `BOOLEAN` | source-reported: true if temperature was out of range |
| `HumidityBreachFlag` | `BOOLEAN` | source-reported: true if humidity was above max |
| `ThresholdBreachFlag` | `BOOLEAN` | source-reported: true if any breach occurred |
| `AlertSeverity` | `VARCHAR` | severity level of the alert (normal, warning, critical) |
| `ReadingQuality` | `VARCHAR` | quality of the sensor reading (valid, suspect, invalid) |
| `DoorOpenFlag` | `VARCHAR` | whether the storage unit door was open (y/n) |
| `LateArrivalFlag` | `VARCHAR` | whether the reading arrived with high latency (y/n) |

---

## 3. Analytical Warehouse Layer (DuckDB Star Schema in `warehouse.duckdb`)

### 3.1 Conformed Dimensions (shared across phases)

| Table | Surrogate Key | Design Pattern | Description |
| :--- | :--- | :--- | :--- |
| **`DimDate`** | `DateKey` | shared calendar dimension (grows automatically as new dates arrive) | `DateKey`, `FullDate`, `Year`, `Quarter`, `Month`, `MonthName`, `YearMonth`, `DayOfMonth`, `DayName`, `IsWeekend`, `Season` |
| **`DimWarehouse`** | `WarehouseKey` | scd type 1 (created by phase 2, reused by phase 3) | `WarehouseKey`, `WarehouseID`, `WarehouseName`, `City`, `Region`, `Country` |

### 3.2 Phase 3 Dimension Tables

| Table | Surrogate Key | Design Pattern | Columns |
| :--- | :--- | :--- | :--- |
| **`DimTime`** | `TimeKey` | generated minute-of-day dimension (1,440 rows, 0000–2359) | `TimeKey`, `HourOfDay`, `MinuteOfHour`, `TimeOfDay`, `HourBand`, `IsBusinessHour`, `DayPeriod`, `HourLabel` |
| **`DimDevice`** | `DeviceKey` | scd type 1 (iot device registry) | `DeviceKey`, `DeviceID`, `DeviceType`, `AssetType`, `SourceStream` |
| **`DimStorageZone`** | `StorageZoneKey` | scd type 2 (tracks threshold changes over time) | `StorageZoneKey`, `StorageZoneID`, `WarehouseKey`, `StorageCondition`, `ZoneMinTempC`, `ZoneMaxTempC`, `MaxHumidityPct`, `EffectiveDate`, `ExpirationDate`, `IsCurrent` |
| **`DimTelemetryProfile`** | `TelemetryProfileKey` | junk dimension (16 distinct flag combinations) | `TelemetryProfileKey`, `AlertSeverity`, `ReadingQuality`, `DoorOpenFlag`, `LateArrivalFlag` |

### 3.3 Fact Tables

| Table | Grain | Foreign Keys | Degenerate Dimensions | Measures |
| :--- | :--- | :--- | :--- | :--- |
| **`FactIoTTelemetry`** | 1 row per sensor reading | `DateKey`, `TimeKey`, `DeviceKey`, `StorageZoneKey`, `WarehouseKey`, `TelemetryProfileKey` | `SensorReadingID`, `ShipmentID`, `SSCC18`, `EventSequenceNumber`, `EventTimestampUTC`, `IngestionTimestampUTC`, `AssetType`, `_batch_id` | `TemperatureC`, `RelativeHumidityPct`, `ShockG`, `BatteryLevelPct`, `SignalStrengthDbm`, `Latitude`, `Longitude`, `DataLatencySeconds`, `ApplicableMinTempC`, `ApplicableMaxTempC`, `ApplicableMaxHumidityPct`, `SourceTemperatureBreachFlag`, `SourceHumidityBreachFlag`, `SourceThresholdBreachFlag`, `CalculatedTemperatureBreachFlag`, `CalculatedHumidityBreachFlag`, `CalculatedThresholdBreachFlag`, `BreachDiscrepancyFlag`, `TemperatureBreachCount`, `HumidityBreachCount`, `ExcursionCount`, `ReadingCount`, `ValidReadingCount`, `CriticalAlertCount` |
| **`FactHourlyThermalExposure`** | 1 row per hour/device/asset/zone/limits | `DateKey`, `TimeKey`, `DeviceKey`, `StorageZoneKey`, `WarehouseKey` | `AssetType`, `ShipmentID`, `SSCC18` | `MinTemperatureC`, `MaxTemperatureC`, `AvgTemperatureC`, `AvgHumidityPct`, `TemperatureSum`, `HumiditySum`, `TemperatureReadingCount`, `HumidityReadingCount`, `ValidReadingCount`, `ReadingCount`, `CalculatedTempBreachCount`, `CalculatedHumidBreachCount`, `CalculatedExcursionCount`, `SourceBreachCount`, `DiscrepancyCount`, `CriticalAlertCount` |

---

## 4. Dimension Table Details

### 4.1 `DimTime` (1,440 rows — one per minute of day)
*used for sub-daily iot analysis. TimeKey = HHMM (0000–2359).*

| Column | Type | Description |
| :--- | :--- | :--- |
| `TimeKey` | `INTEGER` | minute-of-day key in hhmm format (0000–2359) |
| `HourOfDay` | `SMALLINT` | hour component (0–23) |
| `MinuteOfHour` | `SMALLINT` | minute component (0–59) |
| `TimeOfDay` | `VARCHAR(5)` | human-readable time string (hh:mm) |
| `HourBand` | `VARCHAR(20)` | 6-hour time band: night (00–05), morning (06–11), afternoon (12–17), evening (18–23) |
| `IsBusinessHour` | `BOOLEAN` | true if hour is between 8 and 17 inclusive |
| `DayPeriod` | `VARCHAR(10)` | general period: morning, afternoon, evening, night |
| `HourLabel` | `VARCHAR(8)` | display label for chart axis (same as timeofday) |

### 4.2 `DimDevice` (891 devices)
*iot device registry with device type, asset type, and source stream.*

| Column | Type | Description |
| :--- | :--- | :--- |
| `DeviceKey` | `INTEGER` | surrogate key (auto-incremented) |
| `DeviceID` | `VARCHAR(40)` | natural key — unique sensor identifier from source |
| `DeviceType` | `VARCHAR(30)` | type of sensor (temperature-humidity, gps-tracker, shock-vibration, multi-sensor) |
| `AssetType` | `VARCHAR(20)` | what the device monitors (warehousezone, shipment, vehicle) |
| `SourceStream` | `VARCHAR(30)` | which iot gateway or message broker sent the data |

### 4.3 `DimStorageZone` (SCD Type 2 — 24 rows)
*warehouse storage zones with temperature and humidity thresholds. new row created when thresholds change.*

| Column | Type | Description |
| :--- | :--- | :--- |
| `StorageZoneKey` | `INTEGER` | surrogate key (new key per threshold version) |
| `StorageZoneID` | `VARCHAR(30)` | natural key — zone identifier from source |
| `WarehouseKey` | `INTEGER` | fk to conformed DimWarehouse |
| `StorageCondition` | `VARCHAR(30)` | storage condition label (cold storage, ambient, frozen) |
| `ZoneMinTempC` | `DECIMAL(6,2)` | minimum allowed temperature (celsius) |
| `ZoneMaxTempC` | `DECIMAL(6,2)` | maximum allowed temperature (celsius) |
| `MaxHumidityPct` | `DECIMAL(5,2)` | maximum allowed relative humidity (%) |
| `EffectiveDate` | `TIMESTAMP` | scd2: when this threshold version became active |
| `ExpirationDate` | `TIMESTAMP` | scd2: when this version was superseded (null = still active) |
| `IsCurrent` | `BOOLEAN` | scd2: true for the latest version, false for historical |

### 4.4 `DimTelemetryProfile` (Junk Dimension — 16 profiles)
*combines four low-cardinality flags into one key to reduce fact table width.*

| Column | Type | Description |
| :--- | :--- | :--- |
| `TelemetryProfileKey` | `INTEGER` | surrogate key (auto-incremented) |
| `AlertSeverity` | `VARCHAR(12)` | severity level (normal, warning, critical) |
| `ReadingQuality` | `VARCHAR(12)` | reading quality (valid, suspect, invalid) |
| `DoorOpenFlag` | `CHAR(1)` | whether storage door was open (y/n) |
| `LateArrivalFlag` | `CHAR(1)` | whether reading arrived late (y/n) |

---

## 5. Fact Table Details

### 5.1 `FactIoTTelemetry` (310,697 rows after refresh2)
*atomic-grain transactional fact. each row is one sensor reading with temperature, humidity, shock, gps, and dual breach flags.*

**Foreign Keys:**

| Column | Type | Description |
| :--- | :--- | :--- |
| `SensorReadingID` | `VARCHAR(40)` | pk — unique reading id from source (degenerate dimension) |
| `DateKey` | `INTEGER` | fk to DimDate (yyyymmdd) |
| `TimeKey` | `INTEGER` | fk to DimTime (hhmm) |
| `DeviceKey` | `INTEGER` | fk to DimDevice |
| `StorageZoneKey` | `INTEGER` | fk to DimStorageZone (scd2 current version) |
| `WarehouseKey` | `INTEGER` | fk to conformed DimWarehouse |
| `TelemetryProfileKey` | `INTEGER` | fk to DimTelemetryProfile (junk dimension) |

**Degenerate Dimensions:**

| Column | Type | Description |
| :--- | :--- | :--- |
| `ShipmentID` | `VARCHAR(40)` | shipment being monitored (null for warehouse readings) |
| `SSCC18` | `CHAR(18)` | serial shipping container code (gs1 standard) |
| `EventSequenceNumber` | `BIGINT` | sequence number for detecting missing or out-of-order readings |
| `EventTimestampUTC` | `TIMESTAMP` | exact utc timestamp of the sensor reading |
| `IngestionTimestampUTC` | `TIMESTAMP` | when the reading was ingested into the system |
| `AssetType` | `VARCHAR(20)` | type of asset: warehousezone, shipment, vehicle |
| `_batch_id` | `VARCHAR(64)` | lineage: which load batch (initial, refresh1, refresh2) |

**Threshold Snapshots (semi-additive):**

| Column | Type | Description |
| :--- | :--- | :--- |
| `ApplicableMinTempC` | `DECIMAL(6,2)` | min temperature threshold at time of reading |
| `ApplicableMaxTempC` | `DECIMAL(6,2)` | max temperature threshold at time of reading |
| `ApplicableMaxHumidityPct` | `DECIMAL(6,2)` | max humidity threshold at time of reading |

**Breach Flags (additive — sum for counts):**

| Column | Type | Description |
| :--- | :--- | :--- |
| `SourceTemperatureBreachFlag` | `SMALLINT` | source-reported temperature breach (1=breach, 0=ok) |
| `SourceHumidityBreachFlag` | `SMALLINT` | source-reported humidity breach (1=breach, 0=ok) |
| `SourceThresholdBreachFlag` | `SMALLINT` | source-reported combined breach (1=any breach) |
| `CalculatedTemperatureBreachFlag` | `SMALLINT` | dwh-calculated: temp < min or temp > max |
| `CalculatedHumidityBreachFlag` | `SMALLINT` | dwh-calculated: humidity > max threshold |
| `CalculatedThresholdBreachFlag` | `SMALLINT` | dwh-calculated: or of temp and humidity breach |
| `BreachDiscrepancyFlag` | `SMALLINT` | 1 if source and calculated breach flags disagree |

**Additive Counts:**

| Column | Type | Description |
| :--- | :--- | :--- |
| `TemperatureBreachCount` | `SMALLINT` | 1 if calculated temp breach, else 0 (summable) |
| `HumidityBreachCount` | `SMALLINT` | 1 if calculated humidity breach, else 0 (summable) |
| `ExcursionCount` | `SMALLINT` | 1 if any calculated breach (summable) |
| `ReadingCount` | `SMALLINT` | always 1 — atomic grain (summable for row counting) |
| `ValidReadingCount` | `SMALLINT` | 1 if valid quality with non-null temp/thresholds |
| `CriticalAlertCount` | `SMALLINT` | 1 if alertseverity = critical (summable) |

**Non-Additive Measures (use AVG, MIN, MAX — not SUM):**

| Column | Type | Description |
| :--- | :--- | :--- |
| `TemperatureC` | `DECIMAL(7,3)` | temperature reading in celsius |
| `RelativeHumidityPct` | `DECIMAL(6,3)` | relative humidity reading (%) |
| `ShockG` | `DECIMAL(9,3)` | shock/vibration in g-force |
| `BatteryLevelPct` | `DECIMAL(6,3)` | device battery level (%) |
| `SignalStrengthDbm` | `INTEGER` | wireless signal strength (dbm, negative values) |
| `DataLatencySeconds` | `BIGINT` | seconds between event and ingestion |
| `Latitude` | `DECIMAL(9,6)` | gps latitude |
| `Longitude` | `DECIMAL(9,6)` | gps longitude |

---

### 5.2 `FactHourlyThermalExposure` (310,697 rows after refresh2)
*pre-aggregated hourly rollup for dashboard performance. full rebuild on each mart run (delete-all and reinsert from atomic fact).*

**Keys:**

| Column | Type | Description |
| :--- | :--- | :--- |
| `HourlyExposureKey` | `VARCHAR(64)` | pk — md5 hash of datekey, hourkey, devicekey, assettype, shipmentid, sscc18, zonekey, limits |
| `DateKey` | `INTEGER` | fk to DimDate |
| `TimeKey` | `INTEGER` | fk to DimTime (truncated to hour: hh00) |
| `DeviceKey` | `INTEGER` | fk to DimDevice |
| `StorageZoneKey` | `INTEGER` | fk to DimStorageZone |
| `WarehouseKey` | `INTEGER` | fk to DimWarehouse |

**Grain Attributes:**

| Column | Type | Description |
| :--- | :--- | :--- |
| `AssetType` | `VARCHAR(20)` | asset type (part of grain) |
| `ShipmentID` | `VARCHAR(40)` | shipment id (part of grain, null for warehouse readings) |
| `SSCC18` | `CHAR(18)` | container code (part of grain) |
| `ApplicableMinTempC` | `DECIMAL(6,2)` | min temp threshold (part of grain — different thresholds = different rows) |
| `ApplicableMaxTempC` | `DECIMAL(6,2)` | max temp threshold (part of grain) |
| `ApplicableMaxHumidityPct` | `DECIMAL(6,2)` | max humidity threshold (part of grain) |

**Non-Additive Measures:**

| Column | Type | Description |
| :--- | :--- | :--- |
| `MinTemperatureC` | `DOUBLE` | min temperature in this hour |
| `MaxTemperatureC` | `DOUBLE` | max temperature in this hour |
| `AvgTemperatureC` | `DOUBLE` | average temperature (temperaturesum / temperaturereadingcount) |
| `AvgHumidityPct` | `DOUBLE` | average humidity (humiditysum / humidityreadingcount) |

**Additive Measures (summable across hours):**

| Column | Type | Description |
| :--- | :--- | :--- |
| `TemperatureSum` | `DOUBLE` | sum of valid temperature readings (for recomputing averages) |
| `HumiditySum` | `DOUBLE` | sum of valid humidity readings (for recomputing averages) |
| `TemperatureReadingCount` | `BIGINT` | count of valid readings with non-null temperature |
| `HumidityReadingCount` | `BIGINT` | count of valid readings with non-null humidity |
| `ValidReadingCount` | `BIGINT` | count of valid-quality readings in this hour |
| `ReadingCount` | `BIGINT` | total readings in this hour (all qualities) |
| `CalculatedTempBreachCount` | `BIGINT` | number of calculated temperature breaches |
| `CalculatedHumidBreachCount` | `BIGINT` | number of calculated humidity breaches |
| `CalculatedExcursionCount` | `BIGINT` | number of calculated excursions (any breach) |
| `SourceBreachCount` | `BIGINT` | number of source-reported breaches |
| `DiscrepancyCount` | `BIGINT` | source vs calculated breach disagreements |
| `CriticalAlertCount` | `BIGINT` | number of critical-severity readings |

---

## 6. Design Patterns

| Pattern | Where | Why |
| :--- | :--- | :--- |
| **SCD Type 2** | `DimStorageZone` | tracks temperature/humidity threshold changes over time for audit trail |
| **Junk Dimension** | `DimTelemetryProfile` | collapses 4 low-cardinality flags (2×3×2×2 = 16 combos) into one fk |
| **Dual Breach Flags** | `FactIoTTelemetry` | source flags vs dwh-calculated flags allow independent verification |
| **Breach Discrepancy** | `FactIoTTelemetry` | flags where source and calculated breach detection disagree (dq monitoring) |
| **Semi-Additive Thresholds** | `FactIoTTelemetry` | threshold snapshots cannot be summed across time — use latest or point-in-time |
| **Pre-Aggregated Fact** | `FactHourlyThermalExposure` | hourly rollup for dashboard performance; full rebuild ensures consistency |
| **Conformed Dimensions** | `DimDate`, `DimWarehouse` | shared across phase 1, 2, and 3 for cross-mart queries (kimball bus architecture) |
| **Idempotent Loading** | all fact tables | `SensorReadingID` pk prevents duplicate inserts on re-runs |
| **Atomic Grain + ReadingCount=1** | `FactIoTTelemetry` | enables `SUM(ReadingCount)` for row counting in aggregates without count(*) |
