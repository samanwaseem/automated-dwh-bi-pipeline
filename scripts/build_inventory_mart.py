#!/usr/bin/env python3
"""
build_inventory_mart.py  -  Postgres staging  ->  DuckDB star schema (Phase 2: Inventory, Expiry & Replenishment mart)

Reads stg_manufacturing, stg_delivery, stg_warehouse (loaded by `load_staging.py --set inventory`) and builds
the Phase 2 tables inside the SAME warehouse.duckdb as Phase 1, re-using the conformed dimensions:

  conformed (shared with Phase 1)   DimDate (extended to cover expiry dates), DimLocation (warehouse cities added),
                                    DimMedicine (read only, SCD2 version picked by date)
  new dimensions                    DimWarehouse, DimPlant, DimCarrier, DimBatch,
                                    DimInventoryProfile (junk dimension: status / storage / activity flags)
  new facts                         FactInventorySnapshot  periodic snapshot   1 row per lot per day
                                    FactShipment           transaction         1 row per shipment line
                                    FactProduction         accumulating snap.  1 row per manufacturing order

Same rules as Phase 1:
  * everything is loaded in ONE DuckDB transaction; if any check fails the warehouse is rolled back untouched
  * dimensions are merged (new rows inserted, SCD1 attributes updated), facts are appended only if their ID is new,
    FactProduction rows are replaced so their milestone dates fill in (that is what makes it accumulating)
  * running it twice on the same staging data changes nothing (idempotent)
  * FactInventorySnapshot is inserted sorted by SnapshotDateKey, so DuckDB's min/max zone maps skip whole
    date ranges (the Postgres copy is range-partitioned by month in export step 7)

Run Phase 1 build_star_schema.py at least once before this (DimMedicine must exist).

usage (from the scripts folder):
  python build_inventory_mart.py                  # first load or refresh
  python build_inventory_mart.py --full-rebuild   # drop the Phase 2 tables and load them again
"""

import argparse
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
    user=os.getenv("PGUSER", "dwh_user"),
    password=os.getenv("PGPASSWORD", "dwh_pass"),
    dbname=os.getenv("PGDATABASE", "staging"),
)
PG_SCHEMA = os.getenv("PG_SCHEMA", "public")
SRC = {
    "mfg": os.getenv("STG_MANUFACTURING", "stg_manufacturing"),
    "shp": os.getenv("STG_DELIVERY", "stg_delivery"),
    "wh": os.getenv("STG_WAREHOUSE", "stg_warehouse"),
}
WAREHOUSE = os.getenv("WAREHOUSE_DB", str(Path(__file__).resolve().parent / "warehouse.duckdb"))
MAX_DATE = "2035-12-31"   # a date after this in the data is treated as an error (keeps DimDate sane)

log = logging.getLogger("inventory_mart")


class BuildError(Exception):
    """Any data-quality or schema problem. The run stops and the warehouse is rolled back."""


# --------------------------------------------------------------------------------------------- DDL
DDL = {
    "DimWarehouse": """CREATE TABLE IF NOT EXISTS DimWarehouse (
        WarehouseKey INTEGER PRIMARY KEY, WarehouseID VARCHAR(20) NOT NULL, WarehouseGLN VARCHAR(13),
        WarehouseName VARCHAR(100), LocationKey INTEGER, WarehouseTotalCapacityPacks BIGINT)""",
    "DimPlant": """CREATE TABLE IF NOT EXISTS DimPlant (
        PlantKey INTEGER PRIMARY KEY, PlantID VARCHAR(20) NOT NULL, PlantGLN VARCHAR(13), PlantName VARCHAR(100))""",
    "DimCarrier": """CREATE TABLE IF NOT EXISTS DimCarrier (
        CarrierKey INTEGER PRIMARY KEY, CarrierID VARCHAR(20) NOT NULL, CarrierName VARCHAR(100))""",
    "DimBatch": """CREATE TABLE IF NOT EXISTS DimBatch (
        BatchKey INTEGER PRIMARY KEY, ProductionBatchID VARCHAR(30) NOT NULL, ManufacturingOrderID VARCHAR(30),
        PlantKey INTEGER, BatchStatus VARCHAR(20), QualityTestStatus VARCHAR(20), DeviationFlag VARCHAR(1),
        DeviationCategory VARCHAR(60), BatchReleaseDate DATE, ExpiryDate DATE, ShelfLifeDays INTEGER)""",
    "DimInventoryProfile": """CREATE TABLE IF NOT EXISTS DimInventoryProfile (
        InventoryProfileKey INTEGER PRIMARY KEY, InventoryStatus VARCHAR(20) NOT NULL,
        StorageCondition VARCHAR(20) NOT NULL, WarehouseActivityStatus VARCHAR(40) NOT NULL,
        CycleCountPerformedFlag VARCHAR(1) NOT NULL)""",
    "FactInventorySnapshot": """CREATE TABLE IF NOT EXISTS FactInventorySnapshot (
        InventorySnapshotID VARCHAR(20) PRIMARY KEY,
        SnapshotDateKey INTEGER NOT NULL, ExpiryDateKey INTEGER NOT NULL, MedKey INTEGER NOT NULL,
        WarehouseKey INTEGER NOT NULL, BatchKey INTEGER NOT NULL, InventoryProfileKey INTEGER NOT NULL,
        WarehouseLotID VARCHAR(20) NOT NULL, StorageZoneID VARCHAR(30), InboundShipmentID VARCHAR(20),
        InboundShipmentLineNumber INTEGER,
        OpeningQuantityPacks BIGINT, ReceivedQuantityPacks BIGINT, PutawayQuantityPacks BIGINT,
        QuarantineQuantityPacks BIGINT, AvailableQuantityPacks BIGINT, ReservedQuantityPacks BIGINT,
        PickedQuantityPacks BIGINT, ShippedQuantityPacks BIGINT, TransferInQuantityPacks BIGINT,
        TransferOutQuantityPacks BIGINT, DamagedQuantityPacks BIGINT, ExpiredQuantityPacks BIGINT,
        AdjustmentQuantityPacks BIGINT, ClosingQuantityPacks BIGINT,
        CycleCountVariancePacks BIGINT, DockToStockHours DECIMAL(8,2), OrderPickingAccuracyPct DECIMAL(6,2),
        AllocatedBinCapacityPacks BIGINT, UnitCostUSD DECIMAL(12,4), InventoryValueUSD DECIMAL(16,2),
        DaysRemainingShelfLife INTEGER, SourceDaysToExpiry INTEGER,
        StockoutFlag TINYINT, NearExpiryFlag TINYINT, FEFOCompliantFlag TINYINT)""",
    "FactShipment": """CREATE TABLE IF NOT EXISTS FactShipment (
        ShipmentID VARCHAR(20) NOT NULL, ShipmentLineNumber INTEGER NOT NULL,
        DispatchDateKey INTEGER NOT NULL, PromisedDeliveryDateKey INTEGER, ActualDeliveryDateKey INTEGER,
        MedKey INTEGER NOT NULL, BatchKey INTEGER NOT NULL, PlantKey INTEGER NOT NULL,
        WarehouseKey INTEGER NOT NULL, CarrierKey INTEGER NOT NULL,
        SSCC18 VARCHAR(18), SealNumber VARCHAR(30), TransportMode VARCHAR(30), ShipmentStatus VARCHAR(20),
        ColdChainRequiredFlag TINYINT, ShippedQuantityPacks BIGINT, ReceivedQuantityPacks BIGINT,
        DamagedQuantityPacks BIGINT, ShortQuantityPacks BIGINT, DistanceMiles DECIMAL(10,2),
        TransitHours DECIMAL(10,2), TransitDays INTEGER, FreightCostUSD DECIMAL(14,2),
        FreightCostPerPackUSD DECIMAL(12,4), OnTimeFlag TINYINT, InFullFlag TINYINT, OTIFFlag TINYINT,
        TemperatureExcursionFlag TINYINT, DeliveryExceptionReason VARCHAR(80),
        PRIMARY KEY (ShipmentID, ShipmentLineNumber))""",
    "FactProduction": """CREATE TABLE IF NOT EXISTS FactProduction (
        ManufacturingOrderID VARCHAR(30) NOT NULL, BatchKey INTEGER NOT NULL, MedKey INTEGER NOT NULL,
        PlantKey INTEGER NOT NULL, OrderDateKey INTEGER NOT NULL, PlannedStartDateKey INTEGER,
        ActualStartDateKey INTEGER, PlannedCompletionDateKey INTEGER, ActualCompletionDateKey INTEGER,
        BatchReleaseDateKey INTEGER, ExpiryDateKey INTEGER,
        PlannedQuantityPacks BIGINT, ActualQuantityPacks BIGINT, RejectedQuantityPacks BIGINT,
        ReleasedQuantityPacks BIGINT, YieldPct DECIMAL(6,2), ManufacturingLeadTimeDays INTEGER,
        SetupHours DECIMAL(8,2), RunHours DECIMAL(8,2), DowntimeHours DECIMAL(8,2), DelayDays INTEGER,
        LaborCostUSD DECIMAL(14,2), MaterialCostUSD DECIMAL(14,2), OverheadCostUSD DECIMAL(14,2),
        TotalManufacturingCostUSD DECIMAL(14,2), CostPerReleasedPackUSD DECIMAL(12,4),
        ManufacturingPriority VARCHAR(20), DemandSignalSource VARCHAR(60), PlanningRunType VARCHAR(40),
        DelayReason VARCHAR(60))""",
}
TABLE_ORDER = ["DimWarehouse", "DimPlant", "DimCarrier", "DimBatch", "DimInventoryProfile",
               "FactInventorySnapshot", "FactShipment", "FactProduction"]
SHARED = ["DimDate", "DimLocation", "DimMedicine"]


# --------------------------------------------------------------------------------------------- typing
# (column, kind) per staging table. kind: T text, G gtin14, D date, I integer, N(p,s) decimal
MFG_COLS = [("ManufacturingOrderID", "T"), ("ProductionBatchID", "T"), ("MedicineID", "T"), ("GTIN14", "G"),
            ("PlantID", "T"), ("OrderDate", "D"), ("DemandSignalSource", "T"), ("PlanningRunType", "T"),
            ("ManufacturingPriority", "T"), ("PlannedStartDate", "D"), ("PlannedCompletionDate", "D"),
            ("ActualStartDate", "D"), ("ActualCompletionDate", "D"), ("PlannedQuantityPacks", "I"),
            ("ActualQuantityPacks", "I"), ("RejectedQuantityPacks", "I"), ("ReleasedQuantityPacks", "I"),
            ("YieldPct", "N(6,2)"), ("BatchStatus", "T"), ("QualityTestStatus", "T"), ("QualitySampleDate", "D"),
            ("BatchReleaseDate", "D"), ("ExpiryDate", "D"), ("ManufacturingLeadTimeDays", "I"),
            ("SetupHours", "N(8,2)"), ("RunHours", "N(8,2)"), ("DowntimeHours", "N(8,2)"), ("DelayDays", "I"),
            ("DelayReason", "T"), ("LaborCostUSD", "N(14,2)"), ("MaterialCostUSD", "N(14,2)"),
            ("OverheadCostUSD", "N(14,2)"), ("TotalManufacturingCostUSD", "N(14,2)"),
            ("CostPerReleasedPackUSD", "N(12,4)"), ("DeviationFlag", "T"), ("DeviationCategory", "T")]
SHP_COLS = [("ShipmentID", "T"), ("ShipmentLineNumber", "I"), ("SSCC18", "T"), ("ManufacturingOrderID", "T"),
            ("ProductionBatchID", "T"), ("MedicineID", "T"), ("GTIN14", "G"), ("OriginPlantID", "T"),
            ("OriginPlantGLN", "T"), ("OriginPlantName", "T"), ("DestinationWarehouseID", "T"),
            ("DestinationWarehouseGLN", "T"), ("DestinationWarehouseName", "T"), ("DestinationCity", "T"),
            ("DestinationState", "T"), ("DestinationCountryCode", "T"), ("CarrierID", "T"), ("CarrierName", "T"),
            ("TransportMode", "T"), ("ColdChainRequiredFlag", "T"), ("DispatchDate", "D"),
            ("PromisedDeliveryDate", "D"), ("ActualDeliveryDate", "D"), ("ShipmentStatus", "T"),
            ("ShippedQuantityPacks", "I"), ("ReceivedQuantityPacks", "I"), ("DamagedQuantityPacks", "I"),
            ("ShortQuantityPacks", "I"), ("DistanceMiles", "N(10,2)"), ("TransitHours", "N(10,2)"),
            ("OnTimeDeliveryFlag", "T"), ("InFullDeliveryFlag", "T"), ("OTIFFlag", "T"),
            ("FreightCostUSD", "N(14,2)"), ("FreightCostPerPackUSD", "N(12,4)"), ("SealNumber", "T"),
            ("TemperatureExcursionFlag", "T"), ("DeliveryExceptionReason", "T")]
WH_COLS = [("InventorySnapshotID", "T"), ("SnapshotDate", "D"), ("WarehouseLotID", "T"), ("InboundShipmentID", "T"),
           ("InboundShipmentLineNumber", "I"), ("ProductionBatchID", "T"), ("MedicineID", "T"), ("GTIN14", "G"),
           ("WarehouseID", "T"), ("WarehouseGLN", "T"), ("WarehouseName", "T"), ("StorageZoneID", "T"),
           ("StorageCondition", "T"), ("BatchExpiryDate", "D"), ("DaysToExpiry", "I"), ("InventoryStatus", "T"),
           ("OpeningQuantityPacks", "I"), ("ReceivedQuantityPacks", "I"), ("PutawayQuantityPacks", "I"),
           ("QuarantineQuantityPacks", "I"), ("AvailableQuantityPacks", "I"), ("ReservedQuantityPacks", "I"),
           ("PickedQuantityPacks", "I"), ("ShippedQuantityPacks", "I"), ("TransferInQuantityPacks", "I"),
           ("TransferOutQuantityPacks", "I"), ("DamagedQuantityPacks", "I"), ("ExpiredQuantityPacks", "I"),
           ("AdjustmentQuantityPacks", "I"), ("ClosingQuantityPacks", "I"), ("StockoutFlag", "T"),
           ("NearExpiryFlag", "T"), ("FEFOComplianceFlag", "T"), ("CycleCountPerformedFlag", "T"),
           ("CycleCountVariancePacks", "I"), ("DockToStockHours", "N(8,2)"), ("OrderPickingAccuracyPct", "N(6,2)"),
           ("AllocatedBinCapacityPacks", "I"), ("WarehouseTotalCapacityPacks", "I"), ("WarehouseActivityStatus", "T")]
REQUIRED = {  # columns that may never be empty
    "mfg": ["ManufacturingOrderID", "ProductionBatchID", "GTIN14", "PlantID", "OrderDate", "ExpiryDate"],
    "shp": ["ShipmentID", "ShipmentLineNumber", "ProductionBatchID", "GTIN14", "OriginPlantID",
            "DestinationWarehouseID", "CarrierID", "DispatchDate"],
    "wh": ["InventorySnapshotID", "SnapshotDate", "WarehouseLotID", "InboundShipmentID", "InboundShipmentLineNumber",
           "ProductionBatchID", "GTIN14", "WarehouseID", "BatchExpiryDate", "ClosingQuantityPacks"],
}


def _raw(col):
    return f"NULLIF(trim(CAST(\"{col}\" AS VARCHAR)), '')"


def typed_expr(col, kind):
    r = _raw(col)
    if kind == "T":
        return r
    if kind == "G":                                 # GTIN14 stays text, leading zeros restored
        return f"lpad(regexp_replace({r}, '\\.0$', ''), 14, '0')"
    if kind == "D":
        return f"TRY_CAST({r} AS DATE)"
    if kind == "I":
        return f"CAST(round(TRY_CAST({r} AS DOUBLE)) AS BIGINT)"
    if kind.startswith("N"):
        return f"CAST(TRY_CAST({r} AS DOUBLE) AS DECIMAL{kind[1:]})"
    raise ValueError(kind)


def dk(expr):
    """DATE -> yyyymmdd DateKey (NULL stays NULL)."""
    return f"CAST(strftime({expr}, '%Y%m%d') AS INTEGER)"


def flag(expr):
    return f"CASE WHEN upper({expr}) = 'Y' THEN 1 ELSE 0 END"


def count(con, sql):
    return con.execute(sql).fetchall()[0][0]


def rows(con, table):
    return count(con, f"SELECT COUNT(*) FROM {table}")


def next_key(con, table, key):
    return count(con, f"SELECT COALESCE(MAX({key}), 0) + 1 FROM {table}")


# --------------------------------------------------------------------------------------------- read staging
def read_sources():
    try:
        import psycopg2
    except ImportError:
        raise BuildError("psycopg2 is missing: pip install psycopg2-binary")
    out = {}
    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        for key, table in SRC.items():
            cur.execute("SELECT to_regclass(%s)", (f'"{PG_SCHEMA}"."{table}"',))
            if cur.fetchone()[0] is None:
                raise BuildError(f"staging table {table} not found. Run: python load_staging.py --set inventory")
            cur.execute(f'SELECT * FROM "{PG_SCHEMA}"."{table}"')
            out[key] = pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description]).astype(object)
            log.info("staging  %-20s %9s rows", table, f"{len(out[key]):,}")
    return out


def stage_typed(con, sources):
    """Register raw staging frames and create typed temp tables t_mfg, t_shp, t_wh. Fail on bad values."""
    problems = []
    for key, spec in (("mfg", MFG_COLS), ("shp", SHP_COLS), ("wh", WH_COLS)):
        df = sources[key]
        missing = [c for c, _ in spec if c not in df.columns]
        if missing:
            problems.append(f"{SRC[key]}: missing columns {missing}")
            continue
        part = df[[c for c, _ in spec]].astype(object)
        con.register(f"raw_{key}", part.where(part.notna(), None))
        select = ", ".join(f"{typed_expr(c, k)} AS {c}" for c, k in spec)
        con.execute(f"CREATE OR REPLACE TEMP TABLE t_{key} AS SELECT {select} FROM raw_{key}")
        for c, k in spec:
            if k in ("D", "I") or k.startswith("N"):
                bad = count(con, f"SELECT COUNT(*) FROM raw_{key} WHERE {_raw(c)} IS NOT NULL "
                                 f"AND {typed_expr(c, k)} IS NULL")
                if bad:
                    problems.append(f"{SRC[key]}.{c}: {bad} values are not a valid {'date' if k == 'D' else 'number'}")
        for c in REQUIRED[key]:
            n = count(con, f"SELECT COUNT(*) FROM t_{key} WHERE {c} IS NULL")
            if n:
                problems.append(f"{SRC[key]}.{c}: {n} rows are empty")
        con.unregister(f"raw_{key}")
    if problems:
        raise BuildError("staging data problems:\n  - " + "\n  - ".join(problems))
    dupes = [
        ("t_mfg", "ManufacturingOrderID"), ("t_mfg", "ProductionBatchID"),
        ("t_shp", "ShipmentID, ShipmentLineNumber"), ("t_wh", "InventorySnapshotID"),
        ("t_wh", "WarehouseLotID, SnapshotDate"),
    ]
    for table, cols in dupes:
        n = count(con, f"SELECT COUNT(*) FROM (SELECT {cols} FROM {table} GROUP BY {cols} HAVING COUNT(*) > 1)")
        if n:
            problems.append(f"{table}: {n} duplicated values of ({cols})")
    late = count(con, f"""SELECT COUNT(*) FROM (
        SELECT ExpiryDate d FROM t_mfg UNION ALL SELECT BatchExpiryDate FROM t_wh
        UNION ALL SELECT ActualDeliveryDate FROM t_shp) WHERE d > DATE '{MAX_DATE}'""")
    if late:
        problems.append(f"{late} dates are after {MAX_DATE}; check the source data")
    if problems:
        raise BuildError("staging data problems:\n  - " + "\n  - ".join(problems))


# --------------------------------------------------------------------------------------------- dimensions
def check_phase1(con):
    have = {r[0].lower() for r in con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'").fetchall()}
    missing = [t for t in SHARED if t.lower() not in have]
    if missing or rows(con, "DimMedicine") == 0:
        raise BuildError(f"Phase 1 tables {missing or ['DimMedicine (empty)']} not found in {WAREHOUSE}. "
                         f"Run build_star_schema.py first.")
    unknown = count(con, """SELECT COUNT(*) FROM (
        SELECT GTIN14 FROM t_mfg UNION SELECT GTIN14 FROM t_shp UNION SELECT GTIN14 FROM t_wh) g
        WHERE g.GTIN14 NOT IN (SELECT GTIN14 FROM DimMedicine)""")
    if unknown:
        examples = con.execute("""SELECT DISTINCT GTIN14 FROM t_wh WHERE GTIN14 NOT IN (SELECT GTIN14 FROM DimMedicine)
                                  LIMIT 3""").fetchall()
        raise BuildError(f"{unknown} GTIN14 values are not in DimMedicine (examples {examples}). "
                         f"Load the master data with Phase 1 first.")


def extend_dim_date(con):
    lo, hi = con.execute("""SELECT MIN(d), MAX(d) FROM (
        SELECT OrderDate d FROM t_mfg UNION ALL SELECT PlannedStartDate FROM t_mfg
        UNION ALL SELECT ActualStartDate FROM t_mfg UNION ALL SELECT PlannedCompletionDate FROM t_mfg
        UNION ALL SELECT ActualCompletionDate FROM t_mfg UNION ALL SELECT BatchReleaseDate FROM t_mfg
        UNION ALL SELECT ExpiryDate FROM t_mfg UNION ALL SELECT DispatchDate FROM t_shp
        UNION ALL SELECT PromisedDeliveryDate FROM t_shp UNION ALL SELECT ActualDeliveryDate FROM t_shp
        UNION ALL SELECT SnapshotDate FROM t_wh UNION ALL SELECT BatchExpiryDate FROM t_wh
        UNION ALL SELECT MIN(FullDate) FROM DimDate UNION ALL SELECT MAX(FullDate) FROM DimDate) WHERE d IS NOT NULL
        """).fetchall()[0]
    before = rows(con, "DimDate")
    con.execute(f"""INSERT INTO DimDate (DateKey, FullDate, Year, Quarter, Month, MonthName, YearMonth, DayOfMonth,
                                        DayName, IsWeekend, Season)
        SELECT {dk('d')}, d, year(d), quarter(d), month(d), strftime(d, '%B'), strftime(d, '%Y-%m'), day(d),
               strftime(d, '%A'), dayofweek(d) IN (0, 6),
               CASE WHEN month(d) IN (12, 1, 2) THEN 'Winter' WHEN month(d) IN (3, 4, 5) THEN 'Spring'
                    WHEN month(d) IN (6, 7, 8) THEN 'Summer' ELSE 'Autumn' END
        FROM (SELECT CAST(gs AS DATE) d FROM generate_series(TIMESTAMP '{lo}', TIMESTAMP '{hi}', INTERVAL 1 DAY) t(gs))
        WHERE {dk('d')} NOT IN (SELECT DateKey FROM DimDate)""")
    added = rows(con, "DimDate") - before
    if added:
        log.info("DimDate extended by %d days (now %s .. %s)", added, lo, hi)


def load_dim_location(con):
    start = next_key(con, "DimLocation", "LocationKey")
    con.execute(f"""INSERT INTO DimLocation (LocationKey, Country, State, City)
        SELECT {start} - 1 + row_number() OVER (ORDER BY State, City), Country, State, City FROM (
            SELECT DISTINCT COALESCE(DestinationCountryCode, 'US') Country, DestinationState State, DestinationCity City
            FROM t_shp WHERE DestinationCity IS NOT NULL AND DestinationState IS NOT NULL) s
        WHERE NOT EXISTS (SELECT 1 FROM DimLocation l WHERE l.State = s.State AND l.City = s.City)""")


def merge_dim(con, table, key, nat, src_sql, scd1_cols):
    """Insert unseen natural keys with new surrogate keys; update SCD1 columns of existing rows."""
    con.execute(f"CREATE OR REPLACE TEMP TABLE _src AS {src_sql}")
    n = count(con, f"SELECT COUNT(*) FROM (SELECT {nat} FROM _src GROUP BY {nat} HAVING COUNT(*) > 1)")
    if n:
        raise BuildError(f"{table}: {n} natural keys ({nat}) have conflicting attributes in staging")
    if scd1_cols:
        sets = ", ".join(f"{c} = s.{c}" for c in scd1_cols)
        diff = " OR ".join(f"{table}.{c} IS DISTINCT FROM s.{c}" for c in scd1_cols)
        con.execute(f"UPDATE {table} SET {sets} FROM _src s WHERE {table}.{nat} = s.{nat} AND ({diff})")
    cols = [r[0] for r in con.execute("SELECT * FROM _src LIMIT 0").description]
    start = next_key(con, table, key)
    added = count(con, f"SELECT COUNT(*) FROM _src WHERE {nat} NOT IN (SELECT {nat} FROM {table})")
    con.execute(f"""INSERT INTO {table} ({key}, {', '.join(cols)})
        SELECT {start} - 1 + row_number() OVER (ORDER BY {nat}), {', '.join(cols)} FROM _src
        WHERE {nat} NOT IN (SELECT {nat} FROM {table})""")
    con.execute("DROP TABLE _src")
    return added


def load_dimensions(con):
    merge_dim(con, "DimWarehouse", "WarehouseKey", "WarehouseID", """
        SELECT s.WarehouseID, s.WarehouseGLN, s.WarehouseName, l.LocationKey, c.WarehouseTotalCapacityPacks
        FROM (SELECT DestinationWarehouseID WarehouseID, max(DestinationWarehouseGLN) WarehouseGLN,
                     max(DestinationWarehouseName) WarehouseName, max(DestinationState) State, max(DestinationCity) City
              FROM t_shp GROUP BY DestinationWarehouseID) s
        LEFT JOIN DimLocation l ON l.State = s.State AND l.City = s.City
        LEFT JOIN (SELECT WarehouseID, max(WarehouseTotalCapacityPacks) WarehouseTotalCapacityPacks
                   FROM t_wh GROUP BY WarehouseID) c ON c.WarehouseID = s.WarehouseID""",
              ["WarehouseGLN", "WarehouseName", "LocationKey", "WarehouseTotalCapacityPacks"])
    missing_wh = count(con, "SELECT COUNT(DISTINCT WarehouseID) FROM t_wh WHERE WarehouseID NOT IN "
                            "(SELECT WarehouseID FROM DimWarehouse)")
    if missing_wh:
        raise BuildError(f"{missing_wh} warehouses appear in 04 but never as a delivery destination in 03")

    merge_dim(con, "DimPlant", "PlantKey", "PlantID", """
        SELECT p.PlantID, s.PlantGLN, s.PlantName
        FROM (SELECT PlantID FROM t_mfg UNION SELECT OriginPlantID FROM t_shp) p
        LEFT JOIN (SELECT OriginPlantID, max(OriginPlantGLN) PlantGLN, max(OriginPlantName) PlantName
                   FROM t_shp GROUP BY OriginPlantID) s ON s.OriginPlantID = p.PlantID""",
              ["PlantGLN", "PlantName"])

    merge_dim(con, "DimCarrier", "CarrierKey", "CarrierID",
              "SELECT CarrierID, max(CarrierName) CarrierName FROM t_shp GROUP BY CarrierID", ["CarrierName"])

    merge_dim(con, "DimBatch", "BatchKey", "ProductionBatchID", """
        SELECT m.ProductionBatchID, m.ManufacturingOrderID, p.PlantKey, m.BatchStatus, m.QualityTestStatus,
               m.DeviationFlag, m.DeviationCategory, m.BatchReleaseDate, m.ExpiryDate,
               CAST(date_diff('day', m.BatchReleaseDate, m.ExpiryDate) AS INTEGER) ShelfLifeDays
        FROM t_mfg m LEFT JOIN DimPlant p ON p.PlantID = m.PlantID""",
              ["BatchStatus", "QualityTestStatus", "DeviationFlag", "DeviationCategory", "BatchReleaseDate",
               "ExpiryDate", "ShelfLifeDays"])

    # junk dimension: one row per distinct flag combination (no SCD1: the combination IS the key)
    start = next_key(con, "DimInventoryProfile", "InventoryProfileKey")
    con.execute(f"""INSERT INTO DimInventoryProfile
        SELECT {start} - 1 + row_number() OVER (ORDER BY InventoryStatus, StorageCondition, WarehouseActivityStatus,
                                                      CycleCountPerformedFlag), *
        FROM (SELECT DISTINCT COALESCE(InventoryStatus, 'Unknown') InventoryStatus,
                     COALESCE(StorageCondition, 'Unknown') StorageCondition,
                     COALESCE(WarehouseActivityStatus, 'Unknown') WarehouseActivityStatus,
                     COALESCE(CycleCountPerformedFlag, 'N') CycleCountPerformedFlag FROM t_wh) s
        WHERE NOT EXISTS (SELECT 1 FROM DimInventoryProfile p WHERE p.InventoryStatus = s.InventoryStatus
              AND p.StorageCondition = s.StorageCondition AND p.WarehouseActivityStatus = s.WarehouseActivityStatus
              AND p.CycleCountPerformedFlag = s.CycleCountPerformedFlag)""")


# --------------------------------------------------------------------------------------------- facts
MED_VERSION = """
    CREATE OR REPLACE TEMP TABLE _medv AS
    SELECT MedKey, GTIN14, ValidFrom, COALESCE(ValidTo, DATE '9999-12-31') ValidTo,
           ValidFrom = MIN(ValidFrom) OVER (PARTITION BY GTIN14) IsFirst
    FROM DimMedicine"""


def med_key(alias, date_col):
    """SCD2 point-in-time MedKey: version valid on that date; dates before the first version use the first one."""
    return (f"(SELECT v.MedKey FROM _medv v WHERE v.GTIN14 = {alias}.GTIN14 AND "
            f"(({alias}.{date_col} BETWEEN v.ValidFrom AND v.ValidTo) OR ({alias}.{date_col} < v.ValidFrom AND v.IsFirst)) "
            f"ORDER BY v.ValidFrom DESC LIMIT 1)")


def fail_on_missing_keys(con, tmp, key_cols, label):
    for k in key_cols:
        n = count(con, f"SELECT COUNT(*) FROM {tmp} WHERE {k} IS NULL")
        if n:
            raise BuildError(f"{label}: {n} rows found no {k} (the lookup in the dimension failed).")


def load_fact_production(con):
    con.execute(f"""CREATE OR REPLACE TEMP TABLE k_prod AS
        SELECT m.ManufacturingOrderID, b.BatchKey, {med_key('m', 'OrderDate')} MedKey, p.PlantKey,
               {dk('m.OrderDate')} OrderDateKey, {dk('m.PlannedStartDate')} PlannedStartDateKey,
               {dk('m.ActualStartDate')} ActualStartDateKey, {dk('m.PlannedCompletionDate')} PlannedCompletionDateKey,
               {dk('m.ActualCompletionDate')} ActualCompletionDateKey, {dk('m.BatchReleaseDate')} BatchReleaseDateKey,
               {dk('m.ExpiryDate')} ExpiryDateKey,
               m.PlannedQuantityPacks, m.ActualQuantityPacks, m.RejectedQuantityPacks, m.ReleasedQuantityPacks,
               m.YieldPct, CAST(m.ManufacturingLeadTimeDays AS INTEGER) ManufacturingLeadTimeDays, m.SetupHours,
               m.RunHours, m.DowntimeHours, CAST(m.DelayDays AS INTEGER) DelayDays, m.LaborCostUSD, m.MaterialCostUSD,
               m.OverheadCostUSD, m.TotalManufacturingCostUSD, m.CostPerReleasedPackUSD, m.ManufacturingPriority,
               m.DemandSignalSource, m.PlanningRunType, m.DelayReason
        FROM t_mfg m
        LEFT JOIN DimBatch b ON b.ProductionBatchID = m.ProductionBatchID
        LEFT JOIN DimPlant p ON p.PlantID = m.PlantID""")
    fail_on_missing_keys(con, "k_prod", ["BatchKey", "MedKey", "PlantKey", "OrderDateKey"], "FactProduction")
    # accumulating snapshot: replace the rows of these orders so new milestone dates are picked up
    con.execute("DELETE FROM FactProduction WHERE ManufacturingOrderID IN (SELECT ManufacturingOrderID FROM k_prod)")
    con.execute("INSERT INTO FactProduction SELECT * FROM k_prod ORDER BY OrderDateKey")


def load_fact_shipment(con):
    con.execute(f"""CREATE OR REPLACE TEMP TABLE k_shp AS
        SELECT s.ShipmentID, CAST(s.ShipmentLineNumber AS INTEGER) ShipmentLineNumber,
               {dk('s.DispatchDate')} DispatchDateKey, {dk('s.PromisedDeliveryDate')} PromisedDeliveryDateKey,
               {dk('s.ActualDeliveryDate')} ActualDeliveryDateKey, {med_key('s', 'DispatchDate')} MedKey,
               b.BatchKey, p.PlantKey, w.WarehouseKey, c.CarrierKey,
               s.SSCC18, s.SealNumber, s.TransportMode, s.ShipmentStatus, {flag('s.ColdChainRequiredFlag')},
               s.ShippedQuantityPacks, s.ReceivedQuantityPacks, s.DamagedQuantityPacks, s.ShortQuantityPacks,
               s.DistanceMiles, s.TransitHours,
               CAST(date_diff('day', s.DispatchDate, s.ActualDeliveryDate) AS INTEGER) TransitDays,
               s.FreightCostUSD, s.FreightCostPerPackUSD, {flag('s.OnTimeDeliveryFlag')}, {flag('s.InFullDeliveryFlag')},
               {flag('s.OTIFFlag')}, {flag('s.TemperatureExcursionFlag')}, s.DeliveryExceptionReason
        FROM t_shp s
        LEFT JOIN DimBatch b ON b.ProductionBatchID = s.ProductionBatchID
        LEFT JOIN DimPlant p ON p.PlantID = s.OriginPlantID
        LEFT JOIN DimWarehouse w ON w.WarehouseID = s.DestinationWarehouseID
        LEFT JOIN DimCarrier c ON c.CarrierID = s.CarrierID
        WHERE NOT EXISTS (SELECT 1 FROM FactShipment f WHERE f.ShipmentID = s.ShipmentID
                          AND f.ShipmentLineNumber = CAST(s.ShipmentLineNumber AS INTEGER))""")
    fail_on_missing_keys(con, "k_shp", ["DispatchDateKey", "MedKey", "BatchKey", "PlantKey", "WarehouseKey",
                                        "CarrierKey"], "FactShipment")
    con.execute("INSERT INTO FactShipment SELECT * FROM k_shp ORDER BY DispatchDateKey")
    return rows(con, "k_shp")


def load_fact_snapshot(con):
    con.execute(f"""CREATE OR REPLACE TEMP TABLE k_wh AS
        SELECT w.InventorySnapshotID, {dk('w.SnapshotDate')} SnapshotDateKey, {dk('w.BatchExpiryDate')} ExpiryDateKey,
               {med_key('w', 'SnapshotDate')} MedKey, dw.WarehouseKey, b.BatchKey, ip.InventoryProfileKey,
               w.WarehouseLotID, w.StorageZoneID, w.InboundShipmentID,
               CAST(w.InboundShipmentLineNumber AS INTEGER) InboundShipmentLineNumber,
               w.OpeningQuantityPacks, w.ReceivedQuantityPacks, w.PutawayQuantityPacks, w.QuarantineQuantityPacks,
               w.AvailableQuantityPacks, w.ReservedQuantityPacks, w.PickedQuantityPacks, w.ShippedQuantityPacks,
               w.TransferInQuantityPacks, w.TransferOutQuantityPacks, w.DamagedQuantityPacks, w.ExpiredQuantityPacks,
               w.AdjustmentQuantityPacks, w.ClosingQuantityPacks, w.CycleCountVariancePacks, w.DockToStockHours,
               w.OrderPickingAccuracyPct, w.AllocatedBinCapacityPacks,
               CAST(COALESCE(m.CostPerReleasedPackUSD, cur.StandardCost) AS DECIMAL(12,4)) UnitCostUSD,
               CAST(w.ClosingQuantityPacks * COALESCE(m.CostPerReleasedPackUSD, cur.StandardCost) AS DECIMAL(16,2))
                   InventoryValueUSD,
               CAST(date_diff('day', w.SnapshotDate, w.BatchExpiryDate) AS INTEGER) DaysRemainingShelfLife,
               CAST(w.DaysToExpiry AS INTEGER) SourceDaysToExpiry,
               {flag('w.StockoutFlag')}, {flag('w.NearExpiryFlag')}, {flag('w.FEFOComplianceFlag')}
        FROM t_wh w
        LEFT JOIN DimWarehouse dw ON dw.WarehouseID = w.WarehouseID
        LEFT JOIN DimBatch b ON b.ProductionBatchID = w.ProductionBatchID
        LEFT JOIN t_mfg m ON m.ProductionBatchID = w.ProductionBatchID
        LEFT JOIN (SELECT GTIN14, StandardCost FROM DimMedicine WHERE IsCurrent) cur ON cur.GTIN14 = w.GTIN14
        LEFT JOIN DimInventoryProfile ip
               ON ip.InventoryStatus = COALESCE(w.InventoryStatus, 'Unknown')
              AND ip.StorageCondition = COALESCE(w.StorageCondition, 'Unknown')
              AND ip.WarehouseActivityStatus = COALESCE(w.WarehouseActivityStatus, 'Unknown')
              AND ip.CycleCountPerformedFlag = COALESCE(w.CycleCountPerformedFlag, 'N')
        WHERE w.InventorySnapshotID NOT IN (SELECT InventorySnapshotID FROM FactInventorySnapshot)""")
    fail_on_missing_keys(con, "k_wh", ["SnapshotDateKey", "ExpiryDateKey", "MedKey", "WarehouseKey", "BatchKey",
                                       "InventoryProfileKey"], "FactInventorySnapshot")
    # sorted insert = DuckDB row groups hold contiguous date ranges, so date filters skip most of the table
    con.execute("INSERT INTO FactInventorySnapshot SELECT * FROM k_wh ORDER BY SnapshotDateKey, WarehouseKey, MedKey")
    return rows(con, "k_wh")


# --------------------------------------------------------------------------------------------- checks
def run_checks(con):
    problems, warnings = [], []
    parity = [
        ("FactInventorySnapshot", "SELECT COUNT(DISTINCT InventorySnapshotID) FROM t_wh"),
        ("FactShipment", "SELECT COUNT(*) FROM (SELECT DISTINCT ShipmentID, ShipmentLineNumber FROM t_shp)"),
        ("FactProduction", "SELECT COUNT(DISTINCT ManufacturingOrderID) FROM t_mfg"),
    ]
    for fact, sql in parity:
        want, got = count(con, sql), rows(con, fact)
        log.info("row-count parity %-22s staging %9s  warehouse %9s  %s", fact, f"{want:,}", f"{got:,}",
                 "OK" if want == got else "<-- DIFFERENT")
        if want != got:
            problems.append(f"{fact} has {got:,} rows but staging has {want:,}")
    s_stage = count(con, "SELECT COALESCE(SUM(ClosingQuantityPacks), 0) FROM t_wh")
    s_fact = count(con, "SELECT COALESCE(SUM(ClosingQuantityPacks), 0) FROM FactInventorySnapshot")
    if s_stage != s_fact:
        problems.append(f"SUM(ClosingQuantityPacks): staging {s_stage:,} vs warehouse {s_fact:,}")

    fks = {
        "FactInventorySnapshot": [("SnapshotDateKey", "DimDate", "DateKey"), ("ExpiryDateKey", "DimDate", "DateKey"),
                                  ("MedKey", "DimMedicine", "MedKey"), ("WarehouseKey", "DimWarehouse", "WarehouseKey"),
                                  ("BatchKey", "DimBatch", "BatchKey"),
                                  ("InventoryProfileKey", "DimInventoryProfile", "InventoryProfileKey")],
        "FactShipment": [("DispatchDateKey", "DimDate", "DateKey"), ("PromisedDeliveryDateKey", "DimDate", "DateKey"),
                         ("ActualDeliveryDateKey", "DimDate", "DateKey"), ("MedKey", "DimMedicine", "MedKey"),
                         ("BatchKey", "DimBatch", "BatchKey"), ("PlantKey", "DimPlant", "PlantKey"),
                         ("WarehouseKey", "DimWarehouse", "WarehouseKey"), ("CarrierKey", "DimCarrier", "CarrierKey")],
        "FactProduction": [("OrderDateKey", "DimDate", "DateKey"), ("PlannedStartDateKey", "DimDate", "DateKey"),
                           ("ActualStartDateKey", "DimDate", "DateKey"),
                           ("PlannedCompletionDateKey", "DimDate", "DateKey"),
                           ("ActualCompletionDateKey", "DimDate", "DateKey"),
                           ("BatchReleaseDateKey", "DimDate", "DateKey"), ("ExpiryDateKey", "DimDate", "DateKey"),
                           ("MedKey", "DimMedicine", "MedKey"), ("BatchKey", "DimBatch", "BatchKey"),
                           ("PlantKey", "DimPlant", "PlantKey")],
        "DimBatch": [("PlantKey", "DimPlant", "PlantKey")],
        "DimWarehouse": [("LocationKey", "DimLocation", "LocationKey")],
    }
    for table, refs in fks.items():
        for col, dim, dkey in refs:
            orphans = count(con, f"SELECT COUNT(*) FROM {table} t LEFT JOIN {dim} d ON t.{col} = d.{dkey} "
                                 f"WHERE t.{col} IS NOT NULL AND d.{dkey} IS NULL")
            if orphans:
                problems.append(f"{orphans} {table}.{col} values have no row in {dim}")
    unlinked = count(con, """SELECT COUNT(*) FROM FactInventorySnapshot f WHERE NOT EXISTS (
        SELECT 1 FROM FactShipment s WHERE s.ShipmentID = f.InboundShipmentID
        AND s.ShipmentLineNumber = f.InboundShipmentLineNumber)""")
    if unlinked:
        problems.append(f"{unlinked} snapshot rows point to a shipment line that is not in FactShipment")
    dup_prod = count(con, "SELECT COUNT(*) FROM (SELECT ManufacturingOrderID FROM FactProduction "
                          "GROUP BY 1 HAVING COUNT(*) > 1)")
    if dup_prod:
        problems.append(f"{dup_prod} manufacturing orders appear more than once in FactProduction")
    if count(con, "SELECT COUNT(*) <> DATEDIFF('day', MIN(FullDate), MAX(FullDate)) + 1 FROM DimDate"):
        problems.append("DimDate has gaps")

    balance = count(con, """SELECT COUNT(*) FROM FactInventorySnapshot WHERE
        COALESCE(OpeningQuantityPacks,0) + COALESCE(ReceivedQuantityPacks,0) - COALESCE(DamagedQuantityPacks,0)
        - COALESCE(ShippedQuantityPacks,0) + COALESCE(TransferInQuantityPacks,0) - COALESCE(TransferOutQuantityPacks,0)
        - COALESCE(ExpiredQuantityPacks,0) + COALESCE(AdjustmentQuantityPacks,0) <> COALESCE(ClosingQuantityPacks,0)""")
    if balance:
        warnings.append(f"{balance:,} snapshot rows do not balance (Opening + in - out <> Closing), kept as in source")
    dte = count(con, "SELECT COUNT(*) FROM FactInventorySnapshot WHERE SourceDaysToExpiry <> DaysRemainingShelfLife")
    if dte:
        warnings.append(f"{dte:,} rows: source DaysToExpiry differs from the recomputed days remaining")
    for w in warnings:
        log.warning("reconciliation: %s", w)
    if problems:
        raise BuildError("post-load checks failed:\n  - " + "\n  - ".join(problems))
    log.info("reconciliation checks passed (row parity, quantity parity, foreign keys, lineage, DimDate)")


# --------------------------------------------------------------------------------------------- main
def build(sources, db_path=WAREHOUSE, full_rebuild=False):
    con = duckdb.connect(db_path)
    try:
        con.execute("SET memory_limit = '512MB'")
        con.execute("BEGIN")
        if full_rebuild:
            for t in reversed(TABLE_ORDER):
                con.execute(f"DROP TABLE IF EXISTS {t}")
        for t in TABLE_ORDER:
            con.execute(DDL[t])
        stage_typed(con, sources)
        check_phase1(con)
        tracked = SHARED + TABLE_ORDER
        before = {t: rows(con, t) for t in tracked}

        extend_dim_date(con)
        load_dim_location(con)
        load_dimensions(con)
        con.execute(MED_VERSION)
        load_fact_production(con)
        load_fact_shipment(con)
        load_fact_snapshot(con)

        run_checks(con)
        after = {t: rows(con, t) for t in tracked}
        con.execute("COMMIT")
    except Exception:
        try:
            con.execute("ROLLBACK")
        except Exception:
            pass
        raise
    finally:
        con.close()

    log.info("%-22s %10s %10s %10s", "table", "before", "after", "added")
    for t in tracked:
        log.info("%-22s %10s %10s %10s", t, f"{before[t]:,}", f"{after[t]:,}", f"{after[t] - before[t]:+,}")
    return before, after


def main(argv=None):
    ap = argparse.ArgumentParser(description="Build / refresh the Phase 2 inventory star schema in DuckDB")
    ap.add_argument("--db", default=WAREHOUSE)
    ap.add_argument("--full-rebuild", action="store_true", help="drop the Phase 2 tables first (shared dims stay)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", stream=sys.stdout)
    try:
        build(read_sources(), args.db, args.full_rebuild)
    except BuildError as e:
        log.error("BUILD FAILED, warehouse left unchanged:\n%s", e)
        return 1
    log.info("inventory mart OK -> %s", args.db)
    return 0


if __name__ == "__main__":
    sys.exit(main())
