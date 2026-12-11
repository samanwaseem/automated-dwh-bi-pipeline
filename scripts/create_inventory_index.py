#!/usr/bin/env python3
"""
create_inventory_index.py  -  Phase 2 DuckDB indexes for the query layer.

Runs after export_bi. Creates ART indexes on the join / filter columns the dashboard queries use.
Summary tables are rebuilt on every run (CREATE OR REPLACE drops their indexes), so this task re-creates them
each time. CREATE INDEX IF NOT EXISTS makes it safe to run as often as you like.
The Postgres copy already gets its indexes and monthly partitions in export_inventory.py.

usage (from the scripts folder):  python create_inventory_index.py
"""
import logging
import os
import sys
import time
from pathlib import Path

import duckdb

WAREHOUSE = os.getenv("WAREHOUSE_DB", str(Path(__file__).resolve().parent / "warehouse.duckdb"))
INDEXES = [  # (index name, table, columns)
    ("ix_fis_date", "FactInventorySnapshot", "SnapshotDateKey"),
    ("ix_fis_wh_med", "FactInventorySnapshot", "WarehouseKey, MedKey"),
    ("ix_fis_batch", "FactInventorySnapshot", "BatchKey"),
    ("ix_fs_batch", "FactShipment", "BatchKey"),
    ("ix_fs_carrier", "FactShipment", "CarrierKey"),
    ("ix_assd_date", "AggStockStatusDaily", "DateKey"),
    ("ix_assd_wh_med", "AggStockStatusDaily", "WarehouseKey, MedKey"),
    ("ix_aer_date", "AggExpiryRisk", "DateKey"),
    ("ix_afm_month", "AggFEFOMonthly", "MonthDateKey"),
]
log = logging.getLogger("inventory_index")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s", stream=sys.stdout)
    con = duckdb.connect(WAREHOUSE)
    try:
        for name, table, cols in INDEXES:
            t0 = time.time()
            con.execute(f"CREATE INDEX IF NOT EXISTS {name} ON {table} ({cols})")
            log.info("index %-16s on %-22s (%s)  %.2fs", name, table, cols, time.time() - t0)
        n = con.execute("SELECT COUNT(*) FROM duckdb_indexes() WHERE index_name LIKE 'ix_%'").fetchone()[0]
    except Exception as e:
        log.error("INDEX FAILED: %s", e)
        return 1
    finally:
        con.close()
    log.info("inventory indexes OK (%d ix_* indexes in the warehouse)", n)
    return 0


if __name__ == "__main__":
    sys.exit(main())
