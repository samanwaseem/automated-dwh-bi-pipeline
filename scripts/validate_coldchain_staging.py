#!/usr/bin/env python3
"""
validate_phase3_staging.py  -  data-quality gate for Phase 3 IoT staging data.

Runs SQL checks on stg_iot and writes one row per check to validation_results.
ERROR checks that fail stop the pipeline (exit code 1); WARN checks are only recorded.
Nothing in the staging tables is changed.

  python validate_phase3_staging.py                        # validate latest batch
  python validate_phase3_staging.py --batch-id refresh1    # validate specific batch
"""
import argparse
import os
import re
import sys

import psycopg2

PG = dict(
    host=os.getenv("PGHOST", "localhost"),
    port=int(os.getenv("PGPORT", "5433")),
    user=os.getenv("PGUSER", "postgres"),
    password=os.getenv("PGPASSWORD", "postgres"),
    dbname=os.getenv("PGDATABASE", "postgres"),
)
SCHEMA = os.getenv("PG_SCHEMA", "public")
TABLE = os.getenv("STG_IOT", "stg_iot")

RESULT_COLS = ["batch_id", "table_name", "check_name", "severity", "status",
               "failed_rows", "description", "checked_at"]
RESULT_DDL = """CREATE TABLE IF NOT EXISTS validation_results (
    batch_id TEXT, table_name TEXT, check_name TEXT, severity TEXT, status TEXT,
    failed_rows BIGINT, description TEXT, checked_at TIMESTAMP DEFAULT now())"""

NUM_RE = r"^[+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?$"
TS_RE = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}"


def q(name):
    return '"' + name.replace('"', '""') + '"'


def main():
    ap = argparse.ArgumentParser(description="Phase 3: validate IoT staging data")
    ap.add_argument("--batch-id", default=None)
    batch = ap.parse_args().batch_id

    conn = psycopg2.connect(**PG)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(f'SET search_path TO "{SCHEMA}"')

    # ensure validation_results table exists
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name='validation_results' ORDER BY ordinal_position",
        (SCHEMA,),
    )
    have = [r[0] for r in cur.fetchall()]
    if have != RESULT_COLS:
        if have:
            cur.execute("DROP TABLE validation_results")
        cur.execute(RESULT_DDL)

    # resolve batch
    if batch is None:
        try:
            cur.execute(
                "SELECT batch_id FROM load_metrics WHERE table_name=%s "
                "ORDER BY loaded_at DESC LIMIT 1", (TABLE,)
            )
            row = cur.fetchone()
            batch = row[0] if row else "adhoc"
        except psycopg2.Error:
            batch = "adhoc"

    full = f'{q(SCHEMA)}.{q(TABLE)}'

    # get available columns
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name=%s",
        (SCHEMA, TABLE),
    )
    available_cols = {r[0] for r in cur.fetchall()}
    if not available_cols:
        print(f"ERROR: staging table {TABLE} not found. Run load_staging_phase3.py first.")
        return 1

    results = []

    def run(name, severity, desc, sql):
        try:
            cur.execute(sql)
            failed = int(cur.fetchone()[0] or 0)
            status = "PASS" if failed == 0 else ("FAIL" if severity == "ERROR" else "WARN")
        except psycopg2.Error as e:
            failed, status = None, "FAIL"
            desc = f"{desc} (SQL error: {str(e).splitlines()[0]})"
        cur.execute(
            "INSERT INTO validation_results "
            "(batch_id, table_name, check_name, severity, status, failed_rows, description) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s)",
            (batch, TABLE, name, severity, status, failed, desc),
        )
        results.append((name, severity, status, failed))

    def blank(col):
        return f"({q(col)} IS NULL OR btrim({q(col)}) = '')"

    def not_num(col):
        return f"({q(col)} IS NULL OR btrim({q(col)}) !~ '{NUM_RE}')"

    def num(col):
        return f"(CASE WHEN btrim({q(col)}) ~ '{NUM_RE}' THEN btrim({q(col)})::numeric END)"

    def count_where(cond):
        return f"SELECT COUNT(*) FROM {full} WHERE {cond}"

    # ---- reconciliation: row count matches load_metrics ----
    run("reconcile_row_count", "ERROR",
        "table rows = rows reported by load_staging_phase3",
        f"SELECT ABS(COUNT(*) - COALESCE("
        f"(SELECT table_rows_after FROM load_metrics WHERE table_name='{TABLE}' "
        f"ORDER BY loaded_at DESC LIMIT 1), COUNT(*))) FROM {full}")

    run("has_rows", "ERROR", "staging table is not empty",
        f"SELECT CASE WHEN COUNT(*)=0 THEN 1 ELSE 0 END FROM {full}")

    # ---- primary key: SensorReadingID ----
    run("reading_id_not_blank", "ERROR", "SensorReadingID is filled",
        count_where(blank("SensorReadingID")))

    run("reading_id_unique", "ERROR", "SensorReadingID is unique",
        f"SELECT COALESCE(SUM(n),0) FROM "
        f"(SELECT COUNT(*) n FROM {full} GROUP BY {q('SensorReadingID')} HAVING COUNT(*) > 1) x")

    # ---- required columns not blank ----
    for col in ["DeviceID", "DeviceType", "AssetType", "EventTimestampUTC"]:
        run(f"{col.lower()}_not_blank", "ERROR", f"{col} is filled",
            count_where(blank(col)))

    # ---- timestamp format ----
    run("event_ts_format", "ERROR", "EventTimestampUTC is a valid timestamp",
        count_where(f"{q('EventTimestampUTC')} !~ '{TS_RE}'"))

    run("ingestion_ts_format", "WARN", "IngestionTimestampUTC is a valid timestamp",
        count_where(f"NOT {blank('IngestionTimestampUTC')} AND {q('IngestionTimestampUTC')} !~ '{TS_RE}'"))

    # ---- numeric columns ----
    numeric_cols = [
        ("TemperatureC", "ERROR"),
        ("RelativeHumidityPct", "ERROR"),
        ("ShockG", "WARN"),
        ("BatteryLevelPct", "WARN"),
        ("SignalStrengthDbm", "WARN"),
        ("DataLatencySeconds", "WARN"),
        ("StorageMinTempC", "WARN"),
        ("StorageMaxTempC", "WARN"),
        ("MaxHumidityPct", "WARN"),
        ("Latitude", "WARN"),
        ("Longitude", "WARN"),
        ("EventSequenceNumber", "WARN"),
    ]
    for col, sev in numeric_cols:
        if col in available_cols:
            run(f"{col.lower()}_numeric", sev, f"{col} is a valid number",
                count_where(f"NOT {blank(col)} AND " + not_num(col)))

    # ---- range checks ----
    run("humidity_range", "WARN", "RelativeHumidityPct is 0-100",
        count_where(f"NOT {blank('RelativeHumidityPct')} AND "
                    f"btrim({q('RelativeHumidityPct')}) ~ '{NUM_RE}' AND "
                    f"(btrim({q('RelativeHumidityPct')})::numeric < 0 OR "
                    f"btrim({q('RelativeHumidityPct')})::numeric > 100)"))

    run("battery_range", "WARN", "BatteryLevelPct is 0-100",
        count_where(f"NOT {blank('BatteryLevelPct')} AND "
                    f"btrim({q('BatteryLevelPct')}) ~ '{NUM_RE}' AND "
                    f"(btrim({q('BatteryLevelPct')})::numeric < 0 OR "
                    f"btrim({q('BatteryLevelPct')})::numeric > 100)"))

    run("latitude_range", "WARN", "Latitude is -90 to 90",
        count_where(f"NOT {blank('Latitude')} AND "
                    f"btrim({q('Latitude')}) ~ '{NUM_RE}' AND "
                    f"(btrim({q('Latitude')})::numeric < -90 OR "
                    f"btrim({q('Latitude')})::numeric > 90)"))

    run("longitude_range", "WARN", "Longitude is -180 to 180",
        count_where(f"NOT {blank('Longitude')} AND "
                    f"btrim({q('Longitude')}) ~ '{NUM_RE}' AND "
                    f"(btrim({q('Longitude')})::numeric < -180 OR "
                    f"btrim({q('Longitude')})::numeric > 180)"))

    run("temp_min_le_max", "WARN", "StorageMinTempC <= StorageMaxTempC",
        count_where(f"NOT {blank('StorageMinTempC')} AND NOT {blank('StorageMaxTempC')} AND "
                    f"btrim({q('StorageMinTempC')}) ~ '{NUM_RE}' AND "
                    f"btrim({q('StorageMaxTempC')}) ~ '{NUM_RE}' AND "
                    f"btrim({q('StorageMinTempC')})::numeric > btrim({q('StorageMaxTempC')})::numeric"))

    # ---- flag columns: valid values ----
    for col, vals in [
        ("TemperatureBreachFlag", ("Y", "N")),
        ("HumidityBreachFlag", ("Y", "N")),
        ("ThresholdBreachFlag", ("Y", "N")),
        ("DoorOpenFlag", ("Y", "N")),
        ("LateArrivalFlag", ("Y", "N")),
    ]:
        if col in available_cols:
            val_list = ", ".join(f"'{v}'" for v in vals)
            run(f"{col.lower()}_valid", "WARN", f"{col} is one of ({val_list})",
                count_where(f"NOT {blank(col)} AND btrim({q(col)}) NOT IN ({val_list})"))

    for col, vals in [
        ("AlertSeverity", ("Normal", "Warning", "Critical")),
        ("ReadingQuality", ("Valid", "Suspect")),
        ("AssetType", ("WarehouseZone", "Shipment")),
    ]:
        if col in available_cols:
            val_list = ", ".join(f"'{v}'" for v in vals)
            run(f"{col.lower()}_valid", "ERROR", f"{col} is one of ({val_list})",
                count_where(f"NOT {blank(col)} AND btrim({q(col)}) NOT IN ({val_list})"))

    # ---- asset-type consistency ----
    run("warehouse_has_zone", "WARN",
        "WarehouseZone readings have WarehouseID and StorageZoneID",
        count_where(f"btrim({q('AssetType')}) = 'WarehouseZone' AND "
                    f"({blank('WarehouseID')} OR {blank('StorageZoneID')})"))

    run("shipment_has_id", "WARN",
        "Shipment readings have ShipmentID",
        count_where(f"btrim({q('AssetType')}) = 'Shipment' AND {blank('ShipmentID')}"))

    # ---- data latency: not negative ----
    run("latency_non_negative", "WARN", "DataLatencySeconds >= 0",
        count_where(f"NOT {blank('DataLatencySeconds')} AND "
                    f"btrim({q('DataLatencySeconds')}) ~ '{NUM_RE}' AND "
                    f"btrim({q('DataLatencySeconds')})::numeric < 0"))

    # ---- print results ----
    print(f"\nvalidation batch '{batch}'")
    print(f"{'check':32s} {'sev':5s} {'status':8s} failed_rows")
    print("-" * 65)
    for name, sev, status, failed in results:
        print(f"{name:32s} {sev:5s} {status:8s} "
              f"{'' if failed is None else f'{failed:,}'}")

    bad = [r for r in results if r[2] == "FAIL"]
    warn = [r for r in results if r[2] == "WARN"]
    print(f"\n{len(results)} checks: {len(bad)} FAIL, {len(warn)} WARN")

    conn.close()
    if bad:
        print("\nERROR: validation failed, pipeline stopped.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
