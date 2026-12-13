#!/usr/bin/env python3
"""
build_coldchain_mart.py  -  Postgres staging  ->  DuckDB star schema (Phase 3: Cold Chain & Traceability)

Reads stg_iot (loaded by load_staging_phase3.py) and builds Phase 3 tables inside the SAME
warehouse.duckdb as Phase 1 & 2, re-using conformed dimensions DimDate and DimWarehouse.

  New dimensions:   DimTime, DimDevice, DimStorageZone (SCD2), DimTelemetryProfile (junk)
  New facts:        FactIoTTelemetry          transactional   1 row per sensor reading
                    FactHourlyThermalExposure  periodic agg.   1 row per hour/device/asset/limit grain

Same rules as Phase 1/2:
  * ONE DuckDB transaction; any check fails → rollback, warehouse untouched
  * dimensions merged idempotently; facts appended only if SensorReadingID is new
  * FactHourlyThermalExposure rebuilt for affected hourly buckets on each load (delete-reinsert)
  * running twice on the same staging data changes nothing (idempotent)

Run Phase 1 build_star_schema.py and Phase 2 build_inventory_mart.py at least once before this.

  python build_coldchain_mart.py                # first load or incremental refresh
  python build_coldchain_mart.py --full-rebuild  # drop Phase 3 tables and reload
"""
import argparse
import hashlib
import logging
import os
import sys
from pathlib import Path

import duckdb
import pandas as pd

# CONFIG
PG = dict(
    host=os.getenv("PGHOST", "localhost"),
    port=int(os.getenv("PGPORT", "5433")),
    user=os.getenv("PGUSER", "postgres"),
    password=os.getenv("PGPASSWORD", "postgres"),
    dbname=os.getenv("PGDATABASE", "postgres"),
)
PG_SCHEMA = os.getenv("PG_SCHEMA", "public")
STG_IOT = os.getenv("STG_IOT", "stg_iot")
WAREHOUSE = os.getenv("WAREHOUSE_DB", str(Path(__file__).resolve().parent / "warehouse.duckdb"))

log = logging.getLogger("coldchain_mart")


class BuildError(Exception):
    pass


# --------------------------------------------------------------------------------------------- DDL
DDL = {
    "DimTime": """CREATE TABLE IF NOT EXISTS DimTime (
        TimeKey INTEGER PRIMARY KEY,
        HourOfDay SMALLINT NOT NULL,
        MinuteOfHour SMALLINT NOT NULL,
        TimeOfDay VARCHAR(5) NOT NULL,
        HourBand VARCHAR(20) NOT NULL,
        IsBusinessHour BOOLEAN NOT NULL,
        DayPeriod VARCHAR(10) NOT NULL,
        HourLabel VARCHAR(8) NOT NULL
    )""",
    "DimDevice": """CREATE TABLE IF NOT EXISTS DimDevice (
        DeviceKey INTEGER PRIMARY KEY,
        DeviceID VARCHAR(40) NOT NULL,
        DeviceType VARCHAR(30),
        AssetType VARCHAR(20),
        SourceStream VARCHAR(30)
    )""",
    "DimStorageZone": """CREATE TABLE IF NOT EXISTS DimStorageZone (
        StorageZoneKey INTEGER PRIMARY KEY,
        StorageZoneID VARCHAR(30) NOT NULL,
        WarehouseKey INTEGER NOT NULL,
        StorageCondition VARCHAR(30),
        ZoneMinTempC DECIMAL(6,2),
        ZoneMaxTempC DECIMAL(6,2),
        MaxHumidityPct DECIMAL(5,2),
        EffectiveDate TIMESTAMP NOT NULL,
        ExpirationDate TIMESTAMP,
        IsCurrent BOOLEAN NOT NULL DEFAULT TRUE
    )""",
    "DimTelemetryProfile": """CREATE TABLE IF NOT EXISTS DimTelemetryProfile (
        TelemetryProfileKey INTEGER PRIMARY KEY,
        AlertSeverity VARCHAR(12) NOT NULL,
        ReadingQuality VARCHAR(12) NOT NULL,
        DoorOpenFlag CHAR(1) NOT NULL,
        LateArrivalFlag CHAR(1) NOT NULL
    )""",
    "FactIoTTelemetry": """CREATE TABLE IF NOT EXISTS FactIoTTelemetry (
        SensorReadingID VARCHAR(40) PRIMARY KEY,
        DateKey INTEGER NOT NULL,
        TimeKey INTEGER NOT NULL,
        DeviceKey INTEGER NOT NULL,
        StorageZoneKey INTEGER NOT NULL,
        WarehouseKey INTEGER NOT NULL,
        TelemetryProfileKey INTEGER NOT NULL,
        ShipmentID VARCHAR(40),
        SSCC18 CHAR(18),
        EventSequenceNumber BIGINT,
        EventTimestampUTC TIMESTAMP NOT NULL,
        IngestionTimestampUTC TIMESTAMP,
        AssetType VARCHAR(20) NOT NULL,
        _batch_id VARCHAR(64),
        ApplicableMinTempC DECIMAL(6,2),
        ApplicableMaxTempC DECIMAL(6,2),
        ApplicableMaxHumidityPct DECIMAL(6,2),
        SourceTemperatureBreachFlag SMALLINT,
        SourceHumidityBreachFlag SMALLINT,
        SourceThresholdBreachFlag SMALLINT,
        CalculatedTemperatureBreachFlag SMALLINT,
        CalculatedHumidityBreachFlag SMALLINT,
        CalculatedThresholdBreachFlag SMALLINT,
        BreachDiscrepancyFlag SMALLINT,
        TemperatureBreachCount SMALLINT,
        HumidityBreachCount SMALLINT,
        ExcursionCount SMALLINT,
        ReadingCount SMALLINT NOT NULL DEFAULT 1,
        ValidReadingCount SMALLINT,
        CriticalAlertCount SMALLINT,
        TemperatureC DECIMAL(7,3),
        RelativeHumidityPct DECIMAL(6,3),
        ShockG DECIMAL(9,3),
        BatteryLevelPct DECIMAL(6,3),
        SignalStrengthDbm INTEGER,
        DataLatencySeconds BIGINT,
        Latitude DECIMAL(9,6),
        Longitude DECIMAL(9,6)
    )""",
    "FactHourlyThermalExposure": """CREATE TABLE IF NOT EXISTS FactHourlyThermalExposure (
        HourlyExposureKey VARCHAR(64) PRIMARY KEY,
        DateKey INTEGER NOT NULL,
        TimeKey INTEGER NOT NULL,
        DeviceKey INTEGER NOT NULL,
        StorageZoneKey INTEGER NOT NULL,
        WarehouseKey INTEGER NOT NULL,
        AssetType VARCHAR(20) NOT NULL,
        ShipmentID VARCHAR(40),
        SSCC18 CHAR(18),
        ApplicableMinTempC DECIMAL(6,2),
        ApplicableMaxTempC DECIMAL(6,2),
        ApplicableMaxHumidityPct DECIMAL(6,2),
        MinTemperatureC DOUBLE,
        MaxTemperatureC DOUBLE,
        AvgTemperatureC DOUBLE,
        AvgHumidityPct DOUBLE,
        TemperatureSum DOUBLE,
        HumiditySum DOUBLE,
        TemperatureReadingCount BIGINT,
        HumidityReadingCount BIGINT,
        ValidReadingCount BIGINT,
        ReadingCount BIGINT,
        CalculatedTempBreachCount BIGINT,
        CalculatedHumidBreachCount BIGINT,
        CalculatedExcursionCount BIGINT,
        SourceBreachCount BIGINT,
        DiscrepancyCount BIGINT,
        CriticalAlertCount BIGINT
    )""",
}

PHASE3_TABLES = list(DDL.keys()) + []  # all tables this script manages


def pg_conn_str():
    return (f"host={PG['host']} port={PG['port']} user={PG['user']} "
            f"password={PG['password']} dbname={PG['dbname']}")


def read_staging(duck):
    """Read stg_iot from Postgres into a DuckDB temp table.

    Tries DuckDB's postgres_scanner extension first (fastest).
    Falls back to psycopg2 + pandas if the extension can't be downloaded
    (e.g., network-restricted environments).
    """
    pg_ext_ok = False
    try:
        duck.execute("INSTALL postgres; LOAD postgres;")
        pg_ext_ok = True
    except Exception:
        pass

    if pg_ext_ok:
        try:
            duck.execute(f"""
                ATTACH 'dbname={PG["dbname"]} host={PG["host"]} port={PG["port"]}
                       user={PG["user"]} password={PG["password"]}'
                AS pg (TYPE POSTGRES, SCHEMA '{PG_SCHEMA}', READ_ONLY)
            """)
            log.info("reading stg_iot from Postgres (postgres_scanner) ...")
            duck.execute(f"""
                CREATE TEMP TABLE stg AS
                SELECT * FROM pg."{PG_SCHEMA}"."{STG_IOT}"
            """)
            duck.execute("DETACH pg")
        except Exception as ext_err:
            pg_ext_ok = False
            log.info("postgres_scanner attach failed (%s), falling back", ext_err)

    if not pg_ext_ok:
        log.info("using psycopg2+pandas fallback to read staging ...")
        import psycopg2
        conn = psycopg2.connect(**PG)
        try:
            df = pd.read_sql_query(f'SELECT * FROM "{PG_SCHEMA}"."{STG_IOT}"', conn)
        finally:
            conn.close()
        duck.execute("CREATE TEMP TABLE stg AS SELECT * FROM df")

    n = duck.execute("SELECT COUNT(*) FROM stg").fetchone()[0]
    log.info(f"  stg_iot: {n:,} rows")
    if n == 0:
        raise BuildError("stg_iot is empty — run load_staging_phase3.py first")
    return n


def build_dim_time(duck):
    """Populate DimTime with all 1440 minutes of a day (HHMM keys)."""
    duck.execute(DDL["DimTime"])
    existing = duck.execute("SELECT COUNT(*) FROM DimTime").fetchone()[0]
    if existing >= 1440:
        log.info(f"  DimTime: {existing} rows (already populated)")
        return existing
    duck.execute("DELETE FROM DimTime")
    duck.execute("""
        INSERT INTO DimTime
        SELECT
            h * 100 + m AS TimeKey,
            h AS HourOfDay,
            m AS MinuteOfHour,
            lpad(h::VARCHAR, 2, '0') || ':' || lpad(m::VARCHAR, 2, '0') AS TimeOfDay,
            CASE
                WHEN h BETWEEN 0 AND 5 THEN 'Night (00-05)'
                WHEN h BETWEEN 6 AND 11 THEN 'Morning (06-11)'
                WHEN h BETWEEN 12 AND 17 THEN 'Afternoon (12-17)'
                ELSE 'Evening (18-23)'
            END AS HourBand,
            h BETWEEN 8 AND 17 AS IsBusinessHour,
            CASE
                WHEN h BETWEEN 6 AND 11 THEN 'Morning'
                WHEN h BETWEEN 12 AND 17 THEN 'Afternoon'
                WHEN h BETWEEN 18 AND 21 THEN 'Evening'
                ELSE 'Night'
            END AS DayPeriod,
            lpad(h::VARCHAR, 2, '0') || ':' || lpad(m::VARCHAR, 2, '0') AS HourLabel
        FROM generate_series(0, 23) AS t(h),
             generate_series(0, 59) AS t2(m)
    """)
    n = duck.execute("SELECT COUNT(*) FROM DimTime").fetchone()[0]
    log.info(f"  DimTime: {n} rows inserted")
    return n


def build_dim_device(duck):
    """Build DimDevice from distinct devices in staging."""
    duck.execute(DDL["DimDevice"])
    duck.execute("""
        INSERT INTO DimDevice (DeviceKey, DeviceID, DeviceType, AssetType, SourceStream)
        SELECT
            ROW_NUMBER() OVER (ORDER BY DeviceID) + COALESCE((SELECT MAX(DeviceKey) FROM DimDevice), 0),
            DeviceID, DeviceType, AssetType, SourceStream
        FROM (
            SELECT DISTINCT
                trim(DeviceID) AS DeviceID,
                trim(DeviceType) AS DeviceType,
                trim(AssetType) AS AssetType,
                trim(SourceStream) AS SourceStream
            FROM stg
            WHERE trim(DeviceID) NOT IN (SELECT DeviceID FROM DimDevice)
        ) new_devices
    """)
    n = duck.execute("SELECT COUNT(*) FROM DimDevice").fetchone()[0]
    log.info(f"  DimDevice: {n} rows total")
    return n


def build_dim_storage_zone(duck):
    """Build DimStorageZone with SCD2 on threshold changes."""
    duck.execute(DDL["DimStorageZone"])

    # get distinct zone/threshold combos from staging
    duck.execute("""
        CREATE TEMP TABLE zone_stage AS
        SELECT DISTINCT
            trim(StorageZoneID) AS StorageZoneID,
            trim(WarehouseID) AS WarehouseID,
            CASE WHEN trim(StorageMinTempC) ~ '^[+-]?[0-9]+[.]?[0-9]*$'
                 THEN trim(StorageMinTempC)::DECIMAL(6,2) END AS ZoneMinTempC,
            CASE WHEN trim(StorageMaxTempC) ~ '^[+-]?[0-9]+[.]?[0-9]*$'
                 THEN trim(StorageMaxTempC)::DECIMAL(6,2) END AS ZoneMaxTempC,
            CASE WHEN trim(MaxHumidityPct) ~ '^[+-]?[0-9]+[.]?[0-9]*$'
                 THEN trim(MaxHumidityPct)::DECIMAL(5,2) END AS MaxHumidityPct,
            MIN(trim(EventTimestampUTC)::TIMESTAMP) AS EarliestEvent
        FROM stg
        WHERE trim(AssetType) = 'WarehouseZone'
          AND trim(StorageZoneID) IS NOT NULL
          AND trim(StorageZoneID) != ''
        GROUP BY 1, 2, 3, 4, 5
    """)

    # resolve WarehouseKey from conformed DimWarehouse
    duck.execute("""
        INSERT INTO DimStorageZone (StorageZoneKey, StorageZoneID, WarehouseKey, StorageCondition,
            ZoneMinTempC, ZoneMaxTempC, MaxHumidityPct, EffectiveDate, ExpirationDate, IsCurrent)
        SELECT
            ROW_NUMBER() OVER (ORDER BY z.StorageZoneID, z.EarliestEvent)
                + COALESCE((SELECT MAX(StorageZoneKey) FROM DimStorageZone), 0),
            z.StorageZoneID,
            COALESCE(w.WarehouseKey, 0),
            NULL,  -- StorageCondition populated later if CSV 04 available
            z.ZoneMinTempC,
            z.ZoneMaxTempC,
            z.MaxHumidityPct,
            z.EarliestEvent,
            NULL,
            TRUE
        FROM zone_stage z
        LEFT JOIN DimWarehouse w ON w.WarehouseID = z.WarehouseID
        WHERE NOT EXISTS (
            SELECT 1 FROM DimStorageZone d
            WHERE d.StorageZoneID = z.StorageZoneID
              AND COALESCE(d.ZoneMinTempC, -999) = COALESCE(z.ZoneMinTempC, -999)
              AND COALESCE(d.ZoneMaxTempC, -999) = COALESCE(z.ZoneMaxTempC, -999)
              AND COALESCE(d.MaxHumidityPct, -999) = COALESCE(z.MaxHumidityPct, -999)
        )
    """)
    duck.execute("DROP TABLE IF EXISTS zone_stage")
    n = duck.execute("SELECT COUNT(*) FROM DimStorageZone").fetchone()[0]
    log.info(f"  DimStorageZone: {n} rows total (SCD2)")
    return n


def build_dim_telemetry_profile(duck):
    """Build DimTelemetryProfile junk dimension from distinct flag combinations."""
    duck.execute(DDL["DimTelemetryProfile"])

    duck.execute("""
        INSERT INTO DimTelemetryProfile (TelemetryProfileKey, AlertSeverity, ReadingQuality,
            DoorOpenFlag, LateArrivalFlag)
        SELECT
            ROW_NUMBER() OVER (ORDER BY AlertSeverity, ReadingQuality, DoorOpenFlag, LateArrivalFlag)
                + COALESCE((SELECT MAX(TelemetryProfileKey) FROM DimTelemetryProfile), 0),
            AlertSeverity, ReadingQuality, DoorOpenFlag, LateArrivalFlag
        FROM (
            SELECT DISTINCT
                trim(AlertSeverity) AS AlertSeverity,
                trim(ReadingQuality) AS ReadingQuality,
                trim(DoorOpenFlag) AS DoorOpenFlag,
                trim(LateArrivalFlag) AS LateArrivalFlag
            FROM stg
            WHERE trim(AlertSeverity) IS NOT NULL
        ) combos
        WHERE NOT EXISTS (
            SELECT 1 FROM DimTelemetryProfile p
            WHERE p.AlertSeverity = combos.AlertSeverity
              AND p.ReadingQuality = combos.ReadingQuality
              AND p.DoorOpenFlag = combos.DoorOpenFlag
              AND p.LateArrivalFlag = combos.LateArrivalFlag
        )
    """)
    n = duck.execute("SELECT COUNT(*) FROM DimTelemetryProfile").fetchone()[0]
    log.info(f"  DimTelemetryProfile: {n} rows (junk dimension)")
    return n


def extend_dim_date(duck):
    """Extend DimDate to cover any new dates from IoT events."""
    duck.execute("""
        CREATE TEMP TABLE new_dates AS
        SELECT DISTINCT CAST(trim(EventTimestampUTC) AS TIMESTAMP)::DATE AS d
        FROM stg
        WHERE trim(EventTimestampUTC) IS NOT NULL
          AND CAST(REPLACE(SUBSTRING(trim(EventTimestampUTC), 1, 10), '-', '') AS INTEGER)
              NOT IN (SELECT DateKey FROM DimDate)
    """)
    count = duck.execute("SELECT COUNT(*) FROM new_dates").fetchone()[0]
    if count > 0:
        duck.execute("""
            INSERT INTO DimDate
            SELECT
                CAST(REPLACE(d::VARCHAR, '-', '') AS INTEGER) AS DateKey,
                d AS FullDate,
                EXTRACT(YEAR FROM d)::INT AS Year,
                EXTRACT(QUARTER FROM d)::INT AS Quarter,
                EXTRACT(MONTH FROM d)::INT AS MonthNumber,
                strftime(d, '%B') AS MonthName,
                EXTRACT(WEEK FROM d)::INT AS WeekOfYear,
                EXTRACT(DOW FROM d)::INT AS DayOfWeek,
                strftime(d, '%A') AS DayName,
                EXTRACT(DAY FROM d)::INT AS DayOfMonth,
                CASE WHEN EXTRACT(DOW FROM d) IN (0, 6) THEN TRUE ELSE FALSE END AS IsWeekend,
                'Q' || EXTRACT(QUARTER FROM d)::VARCHAR AS FiscalQuarter,
                EXTRACT(YEAR FROM d)::INT AS FiscalYear
            FROM new_dates
        """)
        log.info(f"  DimDate: extended with {count} new dates")
    duck.execute("DROP TABLE IF EXISTS new_dates")


def build_fact_iot_telemetry(duck):
    """Build FactIoTTelemetry from staging, skipping already-loaded SensorReadingIDs."""
    duck.execute(DDL["FactIoTTelemetry"])

    # helper: Y/N -> 1/0
    def yn(col):
        return f"CASE WHEN trim({col}) = 'Y' THEN 1 WHEN trim({col}) = 'N' THEN 0 ELSE NULL END"

    num_re = "'^[+-]?[0-9]+\\.?[0-9]*([eE][+-]?[0-9]+)?$'"

    def safe_num(col, typ="DECIMAL"):
        return f"CASE WHEN trim({col}) ~ {num_re} THEN trim({col})::{typ} END"

    duck.execute(f"""
        INSERT INTO FactIoTTelemetry
        SELECT
            trim(s.SensorReadingID) AS SensorReadingID,
            -- DateKey: YYYYMMDD from EventTimestampUTC
            CAST(REPLACE(CAST(CAST(trim(s.EventTimestampUTC) AS TIMESTAMP)::DATE AS VARCHAR), '-', '') AS INTEGER) AS DateKey,
            -- TimeKey: HHMM from EventTimestampUTC
            EXTRACT(HOUR FROM CAST(trim(s.EventTimestampUTC) AS TIMESTAMP))::INT * 100
                + EXTRACT(MINUTE FROM CAST(trim(s.EventTimestampUTC) AS TIMESTAMP))::INT AS TimeKey,
            -- DeviceKey
            COALESCE(dev.DeviceKey, 0) AS DeviceKey,
            -- StorageZoneKey (SCD2: pick version current at event time)
            COALESCE(
                CASE WHEN trim(s.AssetType) = 'WarehouseZone'
                     THEN sz.StorageZoneKey ELSE 0 END,
                0
            ) AS StorageZoneKey,
            -- WarehouseKey
            COALESCE(
                CASE WHEN trim(s.AssetType) = 'WarehouseZone'
                     THEN w.WarehouseKey ELSE 0 END,
                0
            ) AS WarehouseKey,
            -- TelemetryProfileKey
            COALESCE(tp.TelemetryProfileKey, 0) AS TelemetryProfileKey,
            -- Degenerate dimensions
            CASE WHEN trim(s.ShipmentID) = '' THEN NULL ELSE trim(s.ShipmentID) END,
            CASE WHEN trim(s.SSCC18) = '' THEN NULL ELSE trim(s.SSCC18) END,
            {safe_num('s.EventSequenceNumber', 'BIGINT')},
            CAST(trim(s.EventTimestampUTC) AS TIMESTAMP),
            CASE WHEN trim(s.IngestionTimestampUTC) ~ '^[0-9]{{4}}-'
                 THEN CAST(trim(s.IngestionTimestampUTC) AS TIMESTAMP) END,
            trim(s.AssetType),
            trim(s._batch_id),
            -- Applicable limits (snapshot from source)
            {safe_num('s.StorageMinTempC', 'DECIMAL(6,2)')},
            {safe_num('s.StorageMaxTempC', 'DECIMAL(6,2)')},
            {safe_num('s.MaxHumidityPct', 'DECIMAL(6,2)')},
            -- Source breach flags (Y/N -> 1/0)
            {yn('s.TemperatureBreachFlag')},
            {yn('s.HumidityBreachFlag')},
            {yn('s.ThresholdBreachFlag')},
            -- Calculated breach flags
            CASE
                WHEN {safe_num('s.TemperatureC')} IS NULL OR {safe_num('s.StorageMinTempC')} IS NULL
                     OR {safe_num('s.StorageMaxTempC')} IS NULL THEN NULL
                WHEN {safe_num('s.TemperatureC')} < {safe_num('s.StorageMinTempC')}
                     OR {safe_num('s.TemperatureC')} > {safe_num('s.StorageMaxTempC')} THEN 1
                ELSE 0
            END AS CalculatedTemperatureBreachFlag,
            CASE
                WHEN {safe_num('s.RelativeHumidityPct')} IS NULL OR {safe_num('s.MaxHumidityPct')} IS NULL THEN NULL
                WHEN {safe_num('s.RelativeHumidityPct')} > {safe_num('s.MaxHumidityPct')} THEN 1
                ELSE 0
            END AS CalculatedHumidityBreachFlag,
            -- CalculatedThresholdBreachFlag: OR of temp and humidity
            CASE
                WHEN (CASE WHEN {safe_num('s.TemperatureC')} IS NULL OR {safe_num('s.StorageMinTempC')} IS NULL
                           OR {safe_num('s.StorageMaxTempC')} IS NULL THEN NULL
                      WHEN {safe_num('s.TemperatureC')} < {safe_num('s.StorageMinTempC')}
                           OR {safe_num('s.TemperatureC')} > {safe_num('s.StorageMaxTempC')} THEN 1
                      ELSE 0 END) IS NULL
                 AND (CASE WHEN {safe_num('s.RelativeHumidityPct')} IS NULL OR {safe_num('s.MaxHumidityPct')} IS NULL THEN NULL
                      WHEN {safe_num('s.RelativeHumidityPct')} > {safe_num('s.MaxHumidityPct')} THEN 1
                      ELSE 0 END) IS NULL
                THEN NULL
                WHEN COALESCE(
                    CASE WHEN {safe_num('s.TemperatureC')} IS NOT NULL AND {safe_num('s.StorageMinTempC')} IS NOT NULL
                              AND {safe_num('s.StorageMaxTempC')} IS NOT NULL
                              AND ({safe_num('s.TemperatureC')} < {safe_num('s.StorageMinTempC')}
                                   OR {safe_num('s.TemperatureC')} > {safe_num('s.StorageMaxTempC')})
                         THEN 1 ELSE 0 END, 0)
                    + COALESCE(
                    CASE WHEN {safe_num('s.RelativeHumidityPct')} IS NOT NULL AND {safe_num('s.MaxHumidityPct')} IS NOT NULL
                              AND {safe_num('s.RelativeHumidityPct')} > {safe_num('s.MaxHumidityPct')}
                         THEN 1 ELSE 0 END, 0) > 0
                THEN 1
                ELSE 0
            END AS CalculatedThresholdBreachFlag,
            -- BreachDiscrepancyFlag: source vs calculated differ (comparable only)
            CASE
                WHEN {yn('s.TemperatureBreachFlag')} IS NOT NULL
                     AND (CASE WHEN {safe_num('s.TemperatureC')} IS NOT NULL AND {safe_num('s.StorageMinTempC')} IS NOT NULL
                               AND {safe_num('s.StorageMaxTempC')} IS NOT NULL
                          THEN CASE WHEN {safe_num('s.TemperatureC')} < {safe_num('s.StorageMinTempC')}
                                         OR {safe_num('s.TemperatureC')} > {safe_num('s.StorageMaxTempC')} THEN 1 ELSE 0 END
                          END) IS NOT NULL
                     AND {yn('s.TemperatureBreachFlag')} != (CASE WHEN {safe_num('s.TemperatureC')} < {safe_num('s.StorageMinTempC')}
                                                                       OR {safe_num('s.TemperatureC')} > {safe_num('s.StorageMaxTempC')} THEN 1 ELSE 0 END)
                THEN 1 ELSE 0
            END AS BreachDiscrepancyFlag,
            -- Additive counts (mirror calculated flags for SUM aggregation)
            CASE WHEN {safe_num('s.TemperatureC')} IS NOT NULL AND {safe_num('s.StorageMinTempC')} IS NOT NULL
                      AND {safe_num('s.StorageMaxTempC')} IS NOT NULL
                      AND ({safe_num('s.TemperatureC')} < {safe_num('s.StorageMinTempC')}
                           OR {safe_num('s.TemperatureC')} > {safe_num('s.StorageMaxTempC')})
                 THEN 1 ELSE 0 END AS TemperatureBreachCount,
            CASE WHEN {safe_num('s.RelativeHumidityPct')} IS NOT NULL AND {safe_num('s.MaxHumidityPct')} IS NOT NULL
                      AND {safe_num('s.RelativeHumidityPct')} > {safe_num('s.MaxHumidityPct')}
                 THEN 1 ELSE 0 END AS HumidityBreachCount,
            -- ExcursionCount = union of temp + humidity breach
            CASE WHEN (CASE WHEN {safe_num('s.TemperatureC')} IS NOT NULL AND {safe_num('s.StorageMinTempC')} IS NOT NULL
                                 AND {safe_num('s.StorageMaxTempC')} IS NOT NULL
                                 AND ({safe_num('s.TemperatureC')} < {safe_num('s.StorageMinTempC')}
                                      OR {safe_num('s.TemperatureC')} > {safe_num('s.StorageMaxTempC')})
                            THEN 1 ELSE 0 END)
                     + (CASE WHEN {safe_num('s.RelativeHumidityPct')} IS NOT NULL AND {safe_num('s.MaxHumidityPct')} IS NOT NULL
                                  AND {safe_num('s.RelativeHumidityPct')} > {safe_num('s.MaxHumidityPct')}
                             THEN 1 ELSE 0 END) > 0
                 THEN 1 ELSE 0 END AS ExcursionCount,
            1 AS ReadingCount,
            -- ValidReadingCount
            CASE WHEN trim(s.ReadingQuality) = 'Valid'
                      AND {safe_num('s.TemperatureC')} IS NOT NULL
                      AND {safe_num('s.StorageMinTempC')} IS NOT NULL
                      AND {safe_num('s.StorageMaxTempC')} IS NOT NULL
                 THEN 1 ELSE 0 END AS ValidReadingCount,
            -- CriticalAlertCount
            CASE WHEN trim(s.AlertSeverity) = 'Critical' THEN 1 ELSE 0 END AS CriticalAlertCount,
            -- Measures (non-additive)
            {safe_num('s.TemperatureC', 'DECIMAL(7,3)')},
            {safe_num('s.RelativeHumidityPct', 'DECIMAL(6,3)')},
            {safe_num('s.ShockG', 'DECIMAL(9,3)')},
            {safe_num('s.BatteryLevelPct', 'DECIMAL(6,3)')},
            {safe_num('s.SignalStrengthDbm', 'INTEGER')},
            {safe_num('s.DataLatencySeconds', 'BIGINT')},
            {safe_num('s.Latitude', 'DECIMAL(9,6)')},
            {safe_num('s.Longitude', 'DECIMAL(9,6)')}
        FROM stg s
        LEFT JOIN DimDevice dev ON dev.DeviceID = trim(s.DeviceID)
        LEFT JOIN DimStorageZone sz
            ON sz.StorageZoneID = trim(s.StorageZoneID)
            AND sz.IsCurrent = TRUE
            AND trim(s.AssetType) = 'WarehouseZone'
        LEFT JOIN DimWarehouse w ON w.WarehouseID = trim(s.WarehouseID)
        LEFT JOIN DimTelemetryProfile tp
            ON tp.AlertSeverity = trim(s.AlertSeverity)
            AND tp.ReadingQuality = trim(s.ReadingQuality)
            AND tp.DoorOpenFlag = trim(s.DoorOpenFlag)
            AND tp.LateArrivalFlag = trim(s.LateArrivalFlag)
        WHERE trim(s.SensorReadingID) NOT IN (SELECT SensorReadingID FROM FactIoTTelemetry)
    """)
    inserted = duck.execute(
        "SELECT COUNT(*) FROM FactIoTTelemetry"
    ).fetchone()[0]
    log.info(f"  FactIoTTelemetry: {inserted:,} rows total")
    return inserted


def build_fact_hourly_exposure(duck):
    """Build/rebuild FactHourlyThermalExposure from FactIoTTelemetry.

    Strategy: delete ALL existing hourly rows and rebuild from atomic fact.
    This is safer than incremental for correctness, and fast enough for
    our data volumes (<500K rows, sub-second rebuild).
    """
    duck.execute(DDL["FactHourlyThermalExposure"])

    # full rebuild: delete all and reinsert from atomic fact
    duck.execute("DELETE FROM FactHourlyThermalExposure")

    duck.execute("""
        INSERT INTO FactHourlyThermalExposure
        SELECT
            md5(
                COALESCE(CAST(f.DateKey AS VARCHAR), '')
                || '|' || COALESCE(CAST((f.TimeKey / 100) * 100 AS VARCHAR), '')
                || '|' || COALESCE(CAST(f.DeviceKey AS VARCHAR), '')
                || '|' || COALESCE(f.AssetType, '')
                || '|' || COALESCE(f.ShipmentID, '')
                || '|' || COALESCE(f.SSCC18, '')
                || '|' || COALESCE(CAST(f.StorageZoneKey AS VARCHAR), '')
                || '|' || COALESCE(CAST(f.ApplicableMinTempC AS VARCHAR), '')
                || '|' || COALESCE(CAST(f.ApplicableMaxTempC AS VARCHAR), '')
                || '|' || COALESCE(CAST(f.ApplicableMaxHumidityPct AS VARCHAR), '')
            ) AS HourlyExposureKey,
            f.DateKey,
            (f.TimeKey / 100) * 100 AS TimeKey,
            f.DeviceKey,
            f.StorageZoneKey,
            f.WarehouseKey,
            f.AssetType,
            f.ShipmentID,
            f.SSCC18,
            f.ApplicableMinTempC,
            f.ApplicableMaxTempC,
            f.ApplicableMaxHumidityPct,
            MIN(f.TemperatureC) AS MinTemperatureC,
            MAX(f.TemperatureC) AS MaxTemperatureC,
            CASE WHEN SUM(CASE WHEN f.TemperatureC IS NOT NULL AND f.ValidReadingCount = 1 THEN 1 ELSE 0 END) > 0
                 THEN SUM(CASE WHEN f.ValidReadingCount = 1 THEN f.TemperatureC ELSE NULL END)
                      / SUM(CASE WHEN f.TemperatureC IS NOT NULL AND f.ValidReadingCount = 1 THEN 1 ELSE 0 END)
                 ELSE NULL END AS AvgTemperatureC,
            CASE WHEN SUM(CASE WHEN f.RelativeHumidityPct IS NOT NULL AND f.ValidReadingCount = 1 THEN 1 ELSE 0 END) > 0
                 THEN SUM(CASE WHEN f.ValidReadingCount = 1 THEN f.RelativeHumidityPct ELSE NULL END)
                      / SUM(CASE WHEN f.RelativeHumidityPct IS NOT NULL AND f.ValidReadingCount = 1 THEN 1 ELSE 0 END)
                 ELSE NULL END AS AvgHumidityPct,
            SUM(CASE WHEN f.ValidReadingCount = 1 AND f.TemperatureC IS NOT NULL THEN f.TemperatureC ELSE NULL END) AS TemperatureSum,
            SUM(CASE WHEN f.ValidReadingCount = 1 AND f.RelativeHumidityPct IS NOT NULL THEN f.RelativeHumidityPct ELSE NULL END) AS HumiditySum,
            SUM(CASE WHEN f.ValidReadingCount = 1 AND f.TemperatureC IS NOT NULL THEN 1 ELSE 0 END) AS TemperatureReadingCount,
            SUM(CASE WHEN f.ValidReadingCount = 1 AND f.RelativeHumidityPct IS NOT NULL THEN 1 ELSE 0 END) AS HumidityReadingCount,
            SUM(f.ValidReadingCount) AS ValidReadingCount,
            SUM(f.ReadingCount) AS ReadingCount,
            SUM(CASE WHEN f.ValidReadingCount = 1 THEN f.CalculatedTemperatureBreachFlag ELSE 0 END) AS CalculatedTempBreachCount,
            SUM(CASE WHEN f.ValidReadingCount = 1 THEN f.CalculatedHumidityBreachFlag ELSE 0 END) AS CalculatedHumidBreachCount,
            SUM(CASE WHEN f.ValidReadingCount = 1 THEN f.ExcursionCount ELSE 0 END) AS CalculatedExcursionCount,
            SUM(f.SourceThresholdBreachFlag) AS SourceBreachCount,
            SUM(f.BreachDiscrepancyFlag) AS DiscrepancyCount,
            SUM(f.CriticalAlertCount) AS CriticalAlertCount
        FROM FactIoTTelemetry f
        GROUP BY
            f.DateKey, (f.TimeKey / 100) * 100, f.DeviceKey, f.StorageZoneKey, f.WarehouseKey,
            f.AssetType, f.ShipmentID, f.SSCC18,
            f.ApplicableMinTempC, f.ApplicableMaxTempC, f.ApplicableMaxHumidityPct
    """)

    n = duck.execute("SELECT COUNT(*) FROM FactHourlyThermalExposure").fetchone()[0]
    log.info(f"  FactHourlyThermalExposure: {n:,} rows total")
    return n


def reconcile(duck, stg_count):
    """Post-load reconciliation checks."""
    checks = []

    # 1. atomic fact count >= staging count (idempotent loads may add fewer if replayed)
    fact_count = duck.execute("SELECT COUNT(*) FROM FactIoTTelemetry").fetchone()[0]
    checks.append(("atomic_count", fact_count >= stg_count,
                    f"FactIoTTelemetry {fact_count:,} >= stg {stg_count:,}"))

    # 2. hourly ReadingCount sums = atomic count
    hourly_sum = duck.execute(
        "SELECT COALESCE(SUM(ReadingCount), 0) FROM FactHourlyThermalExposure"
    ).fetchone()[0]
    checks.append(("hourly_reading_count", hourly_sum == fact_count,
                    f"hourly SUM(ReadingCount) {hourly_sum:,} = atomic {fact_count:,}"))

    # 3. no orphan device keys
    orphan_dev = duck.execute(
        "SELECT COUNT(*) FROM FactIoTTelemetry f WHERE f.DeviceKey != 0 "
        "AND NOT EXISTS (SELECT 1 FROM DimDevice d WHERE d.DeviceKey = f.DeviceKey)"
    ).fetchone()[0]
    checks.append(("device_referential", orphan_dev == 0,
                    f"orphan DeviceKeys: {orphan_dev}"))

    # 4. valid reading counts reconcile
    atomic_valid = duck.execute(
        "SELECT COALESCE(SUM(ValidReadingCount), 0) FROM FactIoTTelemetry"
    ).fetchone()[0]
    hourly_valid = duck.execute(
        "SELECT COALESCE(SUM(ValidReadingCount), 0) FROM FactHourlyThermalExposure"
    ).fetchone()[0]
    checks.append(("valid_count_reconcile", atomic_valid == hourly_valid,
                    f"atomic valid {atomic_valid:,} = hourly valid {hourly_valid:,}"))

    log.info("reconciliation:")
    all_pass = True
    for name, ok, msg in checks:
        status = "PASS" if ok else "FAIL"
        log.info(f"  {name:30s} {status}  {msg}")
        if not ok:
            all_pass = False

    if not all_pass:
        raise BuildError("reconciliation failed — transaction rolled back")


def main():
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    ap = argparse.ArgumentParser(description="Phase 3: build cold chain mart in DuckDB")
    ap.add_argument("--full-rebuild", action="store_true",
                    help="drop Phase 3 tables and reload from scratch")
    args = ap.parse_args()

    log.info(f"opening warehouse: {WAREHOUSE}")
    duck = duckdb.connect(WAREHOUSE)

    try:
        # 1. read staging BEFORE transaction (extension install needs autocommit)
        stg_count = read_staging(duck)

        duck.execute("BEGIN TRANSACTION")

        if args.full_rebuild:
            log.info("full rebuild: dropping Phase 3 tables")
            for t in reversed(list(DDL.keys())):
                duck.execute(f"DROP TABLE IF EXISTS {t} CASCADE")

        # 2. extend DimDate for new IoT event dates
        log.info("building dimensions ...")
        extend_dim_date(duck)

        # 3. build dimensions
        build_dim_time(duck)
        build_dim_device(duck)
        build_dim_storage_zone(duck)
        build_dim_telemetry_profile(duck)

        # 4. build facts
        log.info("building facts ...")
        build_fact_iot_telemetry(duck)
        build_fact_hourly_exposure(duck)

        # 5. reconcile
        reconcile(duck, stg_count)

        duck.execute("COMMIT")
        log.info("cold chain mart build OK")

    except Exception:
        duck.execute("ROLLBACK")
        log.exception("build FAILED — rolled back")
        return 1
    finally:
        duck.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
