#!/usr/bin/env python3
"""
validate_inventory_staging.py  -  Phase 2 data-quality checks on stg_manufacturing, stg_delivery, stg_warehouse.

Runs after `load_staging.py --set inventory`. Every check counts the rows that break a rule:
  ERROR    the build cannot work with these rows (missing/duplicate keys, broken links, bad dates or numbers)
  WARNING  a business rule is broken but the row can still be loaded (shown on the dashboard, does not stop the run)

Results are printed and appended to the table staging_check_results (one row per check per run), which the
Data-Engineering dashboard can read. The script exits with code 1 if any ERROR check finds rows, so the
Airflow task fails and the star-schema build does not run on bad data.

  python validate_inventory_staging.py                 # checks every row in staging
  python validate_inventory_staging.py --batch-id refresh1   # checks only the rows of one load
"""
import argparse
import os
import sys

import psycopg2

PG = dict(host=os.getenv("PGHOST", "localhost"), port=int(os.getenv("PGPORT", "5433")),
          user=os.getenv("PGUSER", "postgres"), password=os.getenv("PGPASSWORD", "postgres"),
          dbname=os.getenv("PGDATABASE", "postgres"))
SCHEMA = os.getenv("PG_SCHEMA", "public")
MFG = os.getenv("STG_MANUFACTURING", "stg_manufacturing")
SHP = os.getenv("STG_DELIVERY", "stg_delivery")
WH = os.getenv("STG_WAREHOUSE", "stg_warehouse")
MASTER = os.getenv("STG_MASTER", "stg_master")

RESULTS_DDL = """CREATE TABLE IF NOT EXISTS staging_check_results (
    run_at TIMESTAMP DEFAULT now(), batch_scope TEXT, table_name TEXT, check_name TEXT,
    severity TEXT, rows_checked BIGINT, rows_failed BIGINT, passed BOOLEAN)"""

QTY_02 = ["PlannedQuantityPacks", "ActualQuantityPacks", "RejectedQuantityPacks", "ReleasedQuantityPacks"]
QTY_03 = ["ShippedQuantityPacks", "ReceivedQuantityPacks", "DamagedQuantityPacks", "ShortQuantityPacks"]
QTY_04 = ["OpeningQuantityPacks", "ReceivedQuantityPacks", "PutawayQuantityPacks", "QuarantineQuantityPacks",
          "AvailableQuantityPacks", "ReservedQuantityPacks", "PickedQuantityPacks", "ShippedQuantityPacks",
          "TransferInQuantityPacks", "TransferOutQuantityPacks", "DamagedQuantityPacks", "ExpiredQuantityPacks",
          "ClosingQuantityPacks"]


def c(name):
    return '"' + name + '"'


def num(col):
    """Numeric value of a TEXT column, NULL when empty or not a number."""
    return f"(CASE WHEN pg_input_is_valid({c(col)}, 'numeric') THEN NULLIF({c(col)}, '')::numeric END)"


def dt(col):
    return f"(CASE WHEN pg_input_is_valid({c(col)}, 'date') THEN NULLIF({c(col)}, '')::date END)"


def bad_number(cols):
    """Row has a value that is not a number, or a negative quantity."""
    parts = [f"(NULLIF({c(x)}, '') IS NOT NULL AND NOT pg_input_is_valid({c(x)}, 'numeric'))" for x in cols]
    parts += [f"{num(x)} < 0" for x in cols]
    return " OR ".join(parts)


def bad_date(cols, required):
    parts = [f"(NULLIF({c(x)}, '') IS NOT NULL AND NOT pg_input_is_valid({c(x)}, 'date'))" for x in cols]
    parts += [f"NULLIF({c(x)}, '') IS NULL" for x in required]
    return " OR ".join(parts)


def checks():
    """(table, check name, severity, WHERE condition that marks a FAILED row)."""
    wh_balance = (f"COALESCE({num('OpeningQuantityPacks')},0) + COALESCE({num('ReceivedQuantityPacks')},0)"
                  f" - COALESCE({num('DamagedQuantityPacks')},0) - COALESCE({num('ShippedQuantityPacks')},0)"
                  f" + COALESCE({num('TransferInQuantityPacks')},0) - COALESCE({num('TransferOutQuantityPacks')},0)"
                  f" - COALESCE({num('ExpiredQuantityPacks')},0) + COALESCE({num('AdjustmentQuantityPacks')},0)"
                  f" <> COALESCE({num('ClosingQuantityPacks')},0)")
    return [
        # ---------------- 02 manufacturing
        (MFG, "ManufacturingOrderID missing", "ERROR", 'NULLIF(t."ManufacturingOrderID", \'\') IS NULL'),
        (MFG, "ManufacturingOrderID duplicated", "ERROR",
         f'(SELECT COUNT(*) FROM {MFG} x WHERE x."ManufacturingOrderID" = t."ManufacturingOrderID") > 1'),
        (MFG, "ProductionBatchID missing or duplicated", "ERROR",
         f'NULLIF(t."ProductionBatchID", \'\') IS NULL OR '
         f'(SELECT COUNT(*) FROM {MFG} x WHERE x."ProductionBatchID" = t."ProductionBatchID") > 1'),
        (MFG, "MedicineID not in master data", "ERROR",
         f'NOT EXISTS (SELECT 1 FROM {MASTER} m WHERE m."MedicineID" = t."MedicineID")'),
        (MFG, "GTIN14 not 14 digits", "ERROR", "t.\"GTIN14\" IS NULL OR t.\"GTIN14\" !~ '^[0-9]{14}$'"),
        (MFG, "date not valid", "ERROR",
         bad_date(["OrderDate", "PlannedStartDate", "PlannedCompletionDate", "ActualStartDate",
                   "ActualCompletionDate", "QualitySampleDate", "BatchReleaseDate", "ExpiryDate"],
                  ["OrderDate", "ExpiryDate"])),
        (MFG, "quantity not a number or negative", "ERROR", bad_number(QTY_02)),
        (MFG, "ExpiryDate not after BatchReleaseDate", "WARNING",
         f"{dt('ExpiryDate')} <= {dt('BatchReleaseDate')}"),
        (MFG, "Actual <> Released + Rejected", "WARNING",
         f"{num('ActualQuantityPacks')} <> COALESCE({num('ReleasedQuantityPacks')},0) + COALESCE({num('RejectedQuantityPacks')},0)"),
        # ---------------- 03 delivery
        (SHP, "ShipmentID + line missing or duplicated", "ERROR",
         f'NULLIF(t."ShipmentID", \'\') IS NULL OR (SELECT COUNT(*) FROM {SHP} x WHERE x."ShipmentID" = t."ShipmentID" '
         f'AND x."ShipmentLineNumber" = t."ShipmentLineNumber") > 1'),
        (SHP, "ManufacturingOrderID not in manufacturing", "ERROR",
         f'NOT EXISTS (SELECT 1 FROM {MFG} m WHERE m."ManufacturingOrderID" = t."ManufacturingOrderID" '
         f'AND m."ProductionBatchID" = t."ProductionBatchID")'),
        (SHP, "SSCC18 not 18 digits", "ERROR", "t.\"SSCC18\" IS NULL OR t.\"SSCC18\" !~ '^[0-9]{18}$'"),
        (SHP, "date not valid", "ERROR",
         bad_date(["DispatchDate", "PromisedDeliveryDate", "ActualDeliveryDate"], ["DispatchDate"])),
        (SHP, "quantity not a number or negative", "ERROR", bad_number(QTY_03)),
        (SHP, "ActualDeliveryDate before DispatchDate", "WARNING",
         f"{dt('ActualDeliveryDate')} < {dt('DispatchDate')}"),
        (SHP, "Received <> Shipped - Damaged - Short", "WARNING",
         f"{num('ReceivedQuantityPacks')} <> {num('ShippedQuantityPacks')} - COALESCE({num('DamagedQuantityPacks')},0)"
         f" - COALESCE({num('ShortQuantityPacks')},0)"),
        # ---------------- 04 warehouse
        (WH, "InventorySnapshotID missing or duplicated", "ERROR",
         f'NULLIF(t."InventorySnapshotID", \'\') IS NULL OR '
         f'(SELECT COUNT(*) FROM {WH} x WHERE x."InventorySnapshotID" = t."InventorySnapshotID") > 1'),
        (WH, "lot has two rows on the same day", "ERROR",
         f'(SELECT COUNT(*) FROM {WH} x WHERE x."WarehouseLotID" = t."WarehouseLotID" '
         f'AND x."SnapshotDate" = t."SnapshotDate") > 1'),
        (WH, "lot not linked to a shipment line", "ERROR",
         f'NOT EXISTS (SELECT 1 FROM {SHP} s WHERE s."ShipmentID" = t."InboundShipmentID" '
         f'AND s."ShipmentLineNumber" = t."InboundShipmentLineNumber")'),
        (WH, "date not valid", "ERROR", bad_date(["SnapshotDate", "BatchExpiryDate"], ["SnapshotDate", "BatchExpiryDate"])),
        (WH, "quantity not a number or negative", "ERROR", bad_number(QTY_04)),
        (WH, "GTIN14 not 14 digits", "ERROR", "t.\"GTIN14\" IS NULL OR t.\"GTIN14\" !~ '^[0-9]{14}$'"),
        (WH, "quantity balance broken", "WARNING", wh_balance),
        (WH, "DaysToExpiry <> BatchExpiryDate - SnapshotDate", "WARNING",
         f"{num('DaysToExpiry')} <> ({dt('BatchExpiryDate')} - {dt('SnapshotDate')})"),
    ]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-id", default=None, help="check only rows loaded with this batch id")
    a = ap.parse_args()
    scope = a.batch_id or "all"
    conn = psycopg2.connect(**PG)
    errors = 0
    try:
        with conn, conn.cursor() as cur:
            cur.execute(f'SET search_path TO "{SCHEMA}"')
            cur.execute(RESULTS_DDL)
            for table in (MFG, SHP, WH, MASTER):
                cur.execute("SELECT to_regclass(%s)", (f'"{SCHEMA}"."{table}"',))
                if cur.fetchone()[0] is None:
                    print(f"ERROR: staging table {table} does not exist. Run load_staging.py first.")
                    return 1
            # index the join/duplicate columns so the correlated checks stay fast on 112k+ rows
            cur.execute(f'CREATE INDEX IF NOT EXISTS ix_{MFG}_mo ON {MFG} ("ManufacturingOrderID")')
            cur.execute(f'CREATE INDEX IF NOT EXISTS ix_{MFG}_batch ON {MFG} ("ProductionBatchID")')
            cur.execute(f'CREATE INDEX IF NOT EXISTS ix_{SHP}_key ON {SHP} ("ShipmentID", "ShipmentLineNumber")')
            cur.execute(f'CREATE INDEX IF NOT EXISTS ix_{WH}_id ON {WH} ("InventorySnapshotID")')
            cur.execute(f'CREATE INDEX IF NOT EXISTS ix_{WH}_lotday ON {WH} ("WarehouseLotID", "SnapshotDate")')
            cur.execute(f'ANALYZE {MFG}; ANALYZE {SHP}; ANALYZE {WH};')

            print(f"{'severity':8s} {'table':18s} {'check':48s} {'checked':>9s} {'failed':>8s}")
            for table, name, severity, cond in checks():
                where_scope = "TRUE" if a.batch_id is None else "t._batch_id = %(b)s"
                cur.execute(f"SELECT COUNT(*), COUNT(*) FILTER (WHERE {cond}) FROM {table} t WHERE {where_scope}",
                            {"b": a.batch_id})
                checked, failed = cur.fetchone()
                ok = failed == 0
                if not ok and severity == "ERROR":
                    errors += 1
                cur.execute("INSERT INTO staging_check_results (batch_scope, table_name, check_name, severity, "
                            "rows_checked, rows_failed, passed) VALUES (%s,%s,%s,%s,%s,%s,%s)",
                            (scope, table, name, severity, checked, failed, ok))
                mark = "ok" if ok else ("FAIL" if severity == "ERROR" else "warn")
                print(f"{severity:8s} {table:18s} {name:48s} {checked:>9,} {failed:>8,}  {mark}")
    finally:
        conn.close()
    if errors:
        print(f"\nSTAGING CHECKS FAILED: {errors} error check(s) found bad rows (scope: {scope})")
        return 1
    print(f"\nstaging checks OK (scope: {scope}); warnings are logged in staging_check_results")
    return 0


if __name__ == "__main__":
    sys.exit(main())
