#!/usr/bin/env python3
"""
generate_inventory_batches.py - Phase 2 oversampling for source files 02, 03 and 04.

Writes two refresh batches next to the Phase 1 refresh files:
  data/refresh1/02_manufacturing_data.csv, 03_manufacturer_delivery_data.csv, 04_warehouse_data.csv  (Jan 2026)
  data/refresh2/02_manufacturing_data.csv, 03_manufacturer_delivery_data.csv, 04_warehouse_data.csv  (Feb 2026)

How the new data is made (all rows are NEW, nothing in the baseline is changed):
  02  Manufacturing: the batches released in the same month one year earlier are used as templates.
      Each template is copied with new IDs, all its dates shifted so it is released in the refresh month,
      and its quantities and costs scaled by a random factor 0.90-1.10.
  03  Deliveries: the template batch's shipment lines are copied the same way (same warehouses, carriers,
      transport mode), with new ShipmentID / SSCC18 / SealNumber and the same date shift.
  04  Warehouse snapshots: one row per lot per day for every day of the month.
      - Lots still in stock on the last baseline day carry on from their closing quantity.
      - Every delivered shipment line whose ActualDeliveryDate falls in the month becomes a new lot.
      - Daily usage per medicine x warehouse = Poisson(average daily shipped packs in the last 90 baseline days).
      - Usage is taken from lots First-Expired-First-Out; with a 3% chance the picker takes a later lot
        first, which is what produces FEFOComplianceFlag = 'N'.
      - Quarantine length, damage-on-receipt, bin capacity, dock-to-stock hours, picking accuracy and the
        near-expiry threshold are all learned from the baseline file.
      - Closing = Opening + Received - Damaged - Shipped + TransferIn - TransferOut - Expired + Adjustment
        holds on every row (the script checks it before writing).

Run (from the project root, PowerShell):
  & $py scripts/generate_inventory_batches.py
It also writes data/phase2_generation_stats.csv (row counts per batch) for the data-generation report.
The Phase 1 files already in data/refresh1 and data/refresh2 (01, 05, 06) are not touched.
Run it again at any time: the seeds are fixed, so it writes exactly the same files.
"""
import argparse
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"

BATCHES = [
    {"name": "refresh1", "month": "2026-01", "seed": 1101},
    {"name": "refresh2", "month": "2026-02", "seed": 2202},
]
F_MFG = "02_manufacturing_data.csv"
F_SHP = "03_manufacturer_delivery_data.csv"
F_WH = "04_warehouse_data.csv"

FEFO_ERROR_RATE = 0.03      # chance per medicine x warehouse x day that a later-expiring lot is picked first
CYCLE_COUNT_RATE = 0.002    # chance per available lot per day of a cycle count
USAGE_WINDOW_DAYS = 90      # baseline days used to learn daily usage
SOURCE_SYSTEM = "WMS_DAILY_SNAPSHOT"

MFG_DATE_COLS = ["OrderDate", "PlannedStartDate", "PlannedCompletionDate", "ActualStartDate",
                 "ActualCompletionDate", "QualitySampleDate", "BatchReleaseDate", "ExpiryDate"]
SHP_DATE_COLS = ["DispatchDate", "PromisedDeliveryDate", "ActualDeliveryDate"]


# ----------------------------------------------------------------------------- small helpers

def num(s):
    return pd.to_numeric(s, errors="coerce")


def fnum(x):
    v = pd.to_numeric(x, errors="coerce")
    return 0.0 if pd.isna(v) else float(v)


def fmt_date(ts):
    return "" if pd.isna(ts) else pd.Timestamp(ts).strftime("%Y-%m-%d")


def fmt_int(x):
    return "" if x is None or pd.isna(x) else str(int(round(float(x))))


def fmt_money(x, places=2):
    if x is None or pd.isna(x):
        return ""
    return f"{round(float(x), places):.{places}f}".rstrip("0").rstrip(".")


def shift_date(value, days):
    ts = pd.to_datetime(value, errors="coerce")
    return "" if pd.isna(ts) else fmt_date(ts + pd.Timedelta(days=int(days)))


def shift_timestamp(value, days):
    ts = pd.to_datetime(value, errors="coerce", utc=True)
    return "" if pd.isna(ts) else (ts + pd.Timedelta(days=int(days))).strftime("%Y-%m-%dT%H:%M:%SZ")


def max_trailing_int(series, pattern):
    vals = series.dropna().astype(str).str.extract(pattern)[0].dropna()
    return int(vals.astype(int).max()) if len(vals) else 0


def gs1_check_digit(body):
    total = 0
    for i, ch in enumerate(reversed(body)):
        total += int(ch) * (3 if i % 2 == 0 else 1)
    return str((10 - total % 10) % 10)


class IdFactory:
    """Hands out new IDs that continue after the highest ID in the data seen so far."""

    def __init__(self, mfg, shp, wh):
        self.mo = {}      # order year -> last sequence
        for mo_id in mfg["ManufacturingOrderID"].dropna():
            m = re.match(r"MO-(\d{4})-(\d+)$", mo_id)
            if m:
                self.mo[m.group(1)] = max(self.mo.get(m.group(1), 0), int(m.group(2)))
        self.batch = {}   # (yy, plant) -> last sequence
        for b in mfg["ProductionBatchID"].dropna():
            m = re.match(r"B(\d{2})-(.+)-(\d+)$", b)
            if m:
                key = (m.group(1), m.group(2))
                self.batch[key] = max(self.batch.get(key, 0), int(m.group(3)))
        self.shipment = max_trailing_int(shp["ShipmentID"], r"(\d+)$")
        sscc = shp["SSCC18"].dropna().astype(str)
        sscc = sscc[sscc.str.fullmatch(r"\d{18}")]
        self.sscc_body = int(sscc.str[:17].astype(np.int64).max()) if len(sscc) else 95060010000000000
        self.seal = max_trailing_int(shp["SealNumber"], r"(\d+)$")
        self.lot = max_trailing_int(wh["WarehouseLotID"], r"(\d+)$")
        self.snapshot = max_trailing_int(wh["InventorySnapshotID"], r"(\d+)$")

    def new_mo(self, order_date):
        year = order_date[:4]
        self.mo[year] = self.mo.get(year, 0) + 1
        return f"MO-{year}-{self.mo[year]:05d}"

    def new_batch(self, order_date, plant):
        key = (order_date[2:4], plant)
        self.batch[key] = self.batch.get(key, 0) + 1
        return f"B{key[0]}-{plant}-{self.batch[key]:06d}"

    def new_shipment(self):
        self.shipment += 1
        return f"MFG-SHP-{self.shipment:07d}"

    def new_sscc(self):
        self.sscc_body += 1
        body = f"{self.sscc_body:017d}"
        return body + gs1_check_digit(body)

    def new_seal(self):
        self.seal += 1
        return f"SEAL-{self.seal:08d}"

    def new_lot(self):
        self.lot += 1
        return f"WHLOT-{self.lot:07d}"

    def new_snapshot(self):
        self.snapshot += 1
        return f"INV-{self.snapshot:09d}"


# ----------------------------------------------------------------------------- learned parameters

class Profile:
    """Everything the generator learns from the baseline files."""

    def __init__(self, mfg, shp, wh, rng):
        self.rng = rng
        snap = pd.to_datetime(wh["SnapshotDate"])
        self.baseline_end = snap.max()

        # daily usage per medicine x warehouse (shipped packs per day)
        shipped = num(wh["ShippedQuantityPacks"]).fillna(0)
        recent = snap > self.baseline_end - pd.Timedelta(days=USAGE_WINDOW_DAYS)
        span_all = max(1, (self.baseline_end - snap.min()).days + 1)
        rate_recent = shipped[recent].groupby([wh.loc[recent, "MedicineID"], wh.loc[recent, "WarehouseID"]]).sum() / USAGE_WINDOW_DAYS
        rate_all = shipped.groupby([wh["MedicineID"], wh["WarehouseID"]]).sum() / span_all
        self.rate = rate_all.to_dict()
        self.rate.update({k: v for k, v in rate_recent.to_dict().items() if v > 0})
        positive = [v for v in self.rate.values() if v > 0]
        self.default_rate = float(np.median(positive)) if positive else 50.0

        # quarantine length (days in 'Quarantined' per lot)
        q = wh[wh["InventoryStatus"] == "Quarantined"].groupby("WarehouseLotID").size()
        self.quarantine_days = q.values if len(q) else np.array([2])

        # receipt rows: damage ratio, bin capacity ratio, dock-to-stock hours
        rec = wh[num(wh["ReceivedQuantityPacks"]).fillna(0) > 0]
        received = num(rec["ReceivedQuantityPacks"])
        self.damage_ratio = (num(rec["DamagedQuantityPacks"]).fillna(0) / received).clip(0, 0.2).dropna().values
        putaway = num(rec["PutawayQuantityPacks"]).replace(0, np.nan)
        self.bin_ratio = (num(rec["AllocatedBinCapacityPacks"]) / putaway).clip(1.0, 3.0).dropna().values
        self.dock_hours = rec["DockToStockHours"].dropna().astype(str).values
        if len(self.damage_ratio) == 0:
            self.damage_ratio = np.array([0.0])
        if len(self.bin_ratio) == 0:
            self.bin_ratio = np.array([1.15])
        if len(self.dock_hours) == 0:
            self.dock_hours = np.array(["6.0"])

        # picking accuracy values seen on shipping days
        ship_rows = wh[shipped > 0]
        self.pick_accuracy = ship_rows["OrderPickingAccuracyPct"].dropna().astype(str).values
        if len(self.pick_accuracy) == 0:
            self.pick_accuracy = np.array([""])

        # near-expiry threshold = largest DaysToExpiry that the source flagged as near expiry
        near = num(wh.loc[wh["NearExpiryFlag"] == "Y", "DaysToExpiry"])
        self.near_expiry_days = int(near.max()) if near.notna().any() else 90

        # storage condition per medicine, storage zones per warehouse + condition, warehouse capacity
        self.storage_condition = wh.groupby("MedicineID")["StorageCondition"].agg(lambda s: s.mode().iat[0]).to_dict()
        self.zones = wh.groupby(["WarehouseID", "StorageCondition"])["StorageZoneID"].unique().to_dict()
        self.capacity = wh.groupby("WarehouseID")["WarehouseTotalCapacityPacks"].agg(lambda s: s.mode().iat[0]).to_dict()

    def usage(self, med, wh_id):
        lam = self.rate.get((med, wh_id), 0.0)
        if lam <= 0:
            lam = self.default_rate * 0.25
        return int(self.rng.poisson(lam * self.rng.uniform(0.85, 1.15)))

    def pick(self, values):
        return values[self.rng.integers(0, len(values))]


# ----------------------------------------------------------------------------- files 02 + 03

def make_manufacturing(cfg, mfg_base, shp_base, ids, rng):
    month_start = pd.Timestamp(cfg["month"] + "-01")
    month_end = month_start + pd.offsets.MonthEnd(0)
    anchor = pd.to_datetime(mfg_base["BatchReleaseDate"], errors="coerce").fillna(
        pd.to_datetime(mfg_base["ActualCompletionDate"], errors="coerce"))
    last_year = month_start - pd.DateOffset(years=1)
    templates = mfg_base[(anchor >= last_year) & (anchor < last_year + pd.offsets.MonthBegin(1))]
    if templates.empty:
        recent = mfg_base[anchor > anchor.max() - pd.Timedelta(days=365)]
        templates = recent.sample(n=min(15, len(recent)), random_state=cfg["seed"])

    mfg_rows, shp_rows = [], []
    for _, t in templates.iterrows():
        t_anchor = anchor.loc[t.name]
        new_release = month_start + pd.Timedelta(days=int(rng.integers(0, min(20, month_end.day))))
        offset = (new_release - t_anchor).days
        f = rng.uniform(0.90, 1.10)

        r = t.copy()
        for c in MFG_DATE_COLS:
            r[c] = shift_date(t[c], offset)
        r["RecordCreatedTimestampUTC"] = shift_timestamp(t["RecordCreatedTimestampUTC"], offset)
        r["ManufacturingOrderID"] = ids.new_mo(r["OrderDate"])
        r["ProductionBatchID"] = ids.new_batch(r["OrderDate"], t["PlantID"])

        actual = round(fnum(t["ActualQuantityPacks"]) * f)
        rejected = round(fnum(t["RejectedQuantityPacks"]) * f)
        released = max(0, actual - rejected) if fnum(t["ReleasedQuantityPacks"]) > 0 else 0
        r["ActualQuantityPacks"], r["RejectedQuantityPacks"], r["ReleasedQuantityPacks"] = (
            fmt_int(actual), fmt_int(rejected), fmt_int(released))
        r["YieldPct"] = fmt_money(released / actual * 100 if actual else 0, 2)
        costs = {}
        for c in ["LaborCostUSD", "MaterialCostUSD", "OverheadCostUSD"]:
            costs[c] = round(fnum(t[c]) * f, 2)
            r[c] = fmt_money(costs[c], 2)
        total = round(sum(costs.values()), 2)
        r["TotalManufacturingCostUSD"] = fmt_money(total, 2)
        r["CostPerReleasedPackUSD"] = fmt_money(total / released, 4) if released else ""
        mfg_rows.append(r)

        for _, s in shp_base[shp_base["ManufacturingOrderID"] == t["ManufacturingOrderID"]].iterrows():
            n = s.copy()
            n["ShipmentID"] = ids.new_shipment()
            n["ShipmentLineNumber"] = "1"
            n["SSCC18"] = ids.new_sscc()
            n["SealNumber"] = ids.new_seal() if str(s["SealNumber"]).startswith("SEAL-") else s["SealNumber"]
            n["ManufacturingOrderID"] = r["ManufacturingOrderID"]
            n["ProductionBatchID"] = r["ProductionBatchID"]
            for c in SHP_DATE_COLS:
                n[c] = shift_date(s[c], offset)
            shipped = round(fnum(s["ShippedQuantityPacks"]) * f)
            damaged = round(fnum(s["DamagedQuantityPacks"]) * f)
            short = round(fnum(s["ShortQuantityPacks"]) * f)
            n["ShippedQuantityPacks"], n["DamagedQuantityPacks"], n["ShortQuantityPacks"] = (
                fmt_int(shipped), fmt_int(damaged), fmt_int(short))
            n["ReceivedQuantityPacks"] = fmt_int(max(0, shipped - damaged - short))
            per_pack = num(s["FreightCostPerPackUSD"])
            n["FreightCostUSD"] = fmt_money(per_pack * shipped, 2) if pd.notna(per_pack) else s["FreightCostUSD"]
            shp_rows.append(n)

    mfg = pd.DataFrame(mfg_rows, columns=mfg_base.columns).reset_index(drop=True)
    shp = pd.DataFrame(shp_rows, columns=shp_base.columns).reset_index(drop=True)
    return mfg, shp


# ----------------------------------------------------------------------------- file 04

def lots_from_baseline(wh):
    """Lots that are still in stock on the last baseline day."""
    snap = pd.to_datetime(wh["SnapshotDate"])
    last = wh[snap == snap.max()]
    last = last[num(last["ClosingQuantityPacks"]).fillna(0) > 0]
    lots = {}
    for _, r in last.iterrows():
        lots[r["WarehouseLotID"]] = {
            "WarehouseLotID": r["WarehouseLotID"], "InboundShipmentID": r["InboundShipmentID"],
            "InboundShipmentLineNumber": r["InboundShipmentLineNumber"], "ProductionBatchID": r["ProductionBatchID"],
            "MedicineID": r["MedicineID"], "GTIN14": r["GTIN14"], "WarehouseID": r["WarehouseID"],
            "WarehouseGLN": r["WarehouseGLN"], "WarehouseName": r["WarehouseName"],
            "StorageZoneID": r["StorageZoneID"], "StorageCondition": r["StorageCondition"],
            "BatchExpiryDate": pd.Timestamp(r["BatchExpiryDate"]),
            "AllocatedBinCapacityPacks": r["AllocatedBinCapacityPacks"],
            "WarehouseTotalCapacityPacks": r["WarehouseTotalCapacityPacks"],
            "closing": int(num(r["ClosingQuantityPacks"])),
            "quarantine_left": 1 if r["InventoryStatus"] == "Quarantined" else 0,
        }
    return lots


def new_lot(s, expiry, prof, ids):
    med, wh_id = s["MedicineID"], s["DestinationWarehouseID"]
    cond = prof.storage_condition.get(med, "2-8 C" if s.get("ColdChainRequiredFlag") == "Y" else "15-25 C")
    zones = prof.zones.get((wh_id, cond))
    zone = prof.pick(zones) if zones is not None and len(zones) else f"{wh_id}-{'COLD' if cond == '2-8 C' else 'AMB'}-01"
    return {
        "WarehouseLotID": ids.new_lot(), "InboundShipmentID": s["ShipmentID"],
        "InboundShipmentLineNumber": s["ShipmentLineNumber"], "ProductionBatchID": s["ProductionBatchID"],
        "MedicineID": med, "GTIN14": s["GTIN14"], "WarehouseID": wh_id,
        "WarehouseGLN": s["DestinationWarehouseGLN"], "WarehouseName": s["DestinationWarehouseName"],
        "StorageZoneID": zone, "StorageCondition": cond, "BatchExpiryDate": expiry,
        "AllocatedBinCapacityPacks": None, "WarehouseTotalCapacityPacks": prof.capacity.get(wh_id, ""),
        "closing": 0, "quarantine_left": 0,
    }


def snapshot_row(lot, day, ids, **values):
    row = {
        "InventorySnapshotID": ids.new_snapshot(), "SnapshotDate": fmt_date(day),
        "WarehouseLotID": lot["WarehouseLotID"], "InboundShipmentID": lot["InboundShipmentID"],
        "InboundShipmentLineNumber": lot["InboundShipmentLineNumber"], "ProductionBatchID": lot["ProductionBatchID"],
        "MedicineID": lot["MedicineID"], "GTIN14": lot["GTIN14"], "WarehouseID": lot["WarehouseID"],
        "WarehouseGLN": lot["WarehouseGLN"], "WarehouseName": lot["WarehouseName"],
        "StorageZoneID": lot["StorageZoneID"], "StorageCondition": lot["StorageCondition"],
        "BatchExpiryDate": fmt_date(lot["BatchExpiryDate"]),
        "DaysToExpiry": (lot["BatchExpiryDate"] - day).days,
        "OpeningQuantityPacks": 0, "ReceivedQuantityPacks": 0, "PutawayQuantityPacks": 0,
        "QuarantineQuantityPacks": 0, "AvailableQuantityPacks": 0, "ReservedQuantityPacks": 0,
        "PickedQuantityPacks": 0, "ShippedQuantityPacks": 0, "TransferInQuantityPacks": 0,
        "TransferOutQuantityPacks": 0, "DamagedQuantityPacks": 0, "ExpiredQuantityPacks": 0,
        "AdjustmentQuantityPacks": 0, "ClosingQuantityPacks": 0,
        "StockoutFlag": "N", "NearExpiryFlag": "N", "FEFOComplianceFlag": "Y",
        "CycleCountPerformedFlag": "N", "CycleCountVariancePacks": 0,
        "DockToStockHours": "", "OrderPickingAccuracyPct": "",
        "AllocatedBinCapacityPacks": lot["AllocatedBinCapacityPacks"],
        "WarehouseTotalCapacityPacks": lot["WarehouseTotalCapacityPacks"],
        "WarehouseActivityStatus": "Pick and dispatch", "SourceSystem": SOURCE_SYSTEM,
    }
    row.update(values)
    return row


def simulate_month(cfg, lots, pending, prof, ids, rng):
    """Daily snapshots for one month. `lots` is changed in place and carries on to the next month."""
    month_start = pd.Timestamp(cfg["month"] + "-01")
    month_end = month_start + pd.offsets.MonthEnd(0)
    pending = pending.assign(_d=pd.to_datetime(pending["ActualDeliveryDate"]))
    rows = []

    for day in pd.date_range(month_start, month_end, freq="D"):
        # 1. receipts: new lots enter quarantine
        received_today = set()
        for _, s in pending[pending["_d"] == day].iterrows():
            lot = new_lot(s, s["_expiry"], prof, ids)
            received = int(num(s["ReceivedQuantityPacks"]))
            damaged = int(round(received * prof.pick(prof.damage_ratio)))
            putaway = received - damaged
            lot["AllocatedBinCapacityPacks"] = str(int(np.ceil(putaway * prof.pick(prof.bin_ratio) / 100.0) * 100))
            lot["closing"] = putaway
            lot["quarantine_left"] = max(0, int(prof.pick(prof.quarantine_days)) - 1)
            rows.append(snapshot_row(
                lot, day, ids, ReceivedQuantityPacks=received, DamagedQuantityPacks=damaged,
                PutawayQuantityPacks=putaway, QuarantineQuantityPacks=putaway, ClosingQuantityPacks=putaway,
                InventoryStatus="Quarantined", WarehouseActivityStatus="Receive and putaway",
                DockToStockHours=prof.pick(prof.dock_hours),
                NearExpiryFlag="Y" if (lot["BatchExpiryDate"] - day).days <= prof.near_expiry_days else "N"))
            lots[lot["WarehouseLotID"]] = lot
            received_today.add(lot["WarehouseLotID"])

        # 2. existing lots, handled per medicine x warehouse
        groups = {}
        for lot_id, lot in lots.items():
            if lot_id not in received_today:
                groups.setdefault((lot["MedicineID"], lot["WarehouseID"]), []).append(lot)

        finished = []
        for (med, wh_id), group in groups.items():
            day_rows = []
            available = []
            for lot in group:
                dte = (lot["BatchExpiryDate"] - day).days
                if dte <= 0:                                   # expired: write off everything
                    day_rows.append(snapshot_row(
                        lot, day, ids, OpeningQuantityPacks=lot["closing"], ExpiredQuantityPacks=lot["closing"],
                        InventoryStatus="Expired", WarehouseActivityStatus="Expiry disposal pending"))
                    finished.append(lot["WarehouseLotID"])
                elif lot["quarantine_left"] > 0:               # still in quarantine
                    lot["quarantine_left"] -= 1
                    day_rows.append(snapshot_row(
                        lot, day, ids, OpeningQuantityPacks=lot["closing"], QuarantineQuantityPacks=lot["closing"],
                        ClosingQuantityPacks=lot["closing"], InventoryStatus="Quarantined",
                        WarehouseActivityStatus="Storage monitoring",
                        NearExpiryFlag="Y" if dte <= prof.near_expiry_days else "N"))
                else:
                    available.append(lot)

            # FEFO allocation of today's usage
            demand = prof.usage(med, wh_id)
            fefo = sorted(available, key=lambda l: (l["BatchExpiryDate"], l["WarehouseLotID"]))
            order = list(fefo)
            if len(order) >= 2 and rng.random() < FEFO_ERROR_RATE:
                j = int(rng.integers(1, len(order)))
                order.insert(0, order.pop(j))                  # picker takes a later-expiring lot first
            ship = {}
            left = demand
            for lot in order:
                take = min(left, lot["closing"])
                ship[lot["WarehouseLotID"]] = take
                left -= take
            unmet = left > 0
            closing_after = {l["WarehouseLotID"]: l["closing"] - ship[l["WarehouseLotID"]] for l in fefo}

            for pos, lot in enumerate(fefo):
                lot_id = lot["WarehouseLotID"]
                opening, shipped = lot["closing"], ship[lot_id]
                adjustment, counted, activity = 0, "N", "Pick and dispatch"
                if rng.random() < CYCLE_COUNT_RATE:
                    counted, activity = "Y", "Cycle count"
                    adjustment = max(int(rng.integers(-3, 4)), -(opening - shipped))
                closing = opening - shipped + adjustment
                earlier_left = any(closing_after[e["WarehouseLotID"]] > 0 for e in fefo[:pos])
                fefo_flag = "N" if shipped > 0 and earlier_left else "Y"
                dte = (lot["BatchExpiryDate"] - day).days
                if closing == 0:
                    status = "Depleted"
                    finished.append(lot_id)
                elif dte <= prof.near_expiry_days:
                    status = "Near expiry"
                else:
                    status = "Available"
                reserved = int(round(closing * rng.uniform(0.05, 0.12))) if closing > 0 else 0
                day_rows.append(snapshot_row(
                    lot, day, ids, OpeningQuantityPacks=opening, ShippedQuantityPacks=shipped,
                    PickedQuantityPacks=shipped, AdjustmentQuantityPacks=adjustment,
                    CycleCountPerformedFlag=counted, CycleCountVariancePacks=adjustment,
                    ClosingQuantityPacks=closing, AvailableQuantityPacks=closing - reserved,
                    ReservedQuantityPacks=reserved, InventoryStatus=status, WarehouseActivityStatus=activity,
                    FEFOComplianceFlag=fefo_flag, NearExpiryFlag="Y" if status == "Near expiry" else "N",
                    OrderPickingAccuracyPct=prof.pick(prof.pick_accuracy) if shipped > 0 else ""))
                lot["closing"] = closing

            if unmet:
                for r in day_rows:
                    r["StockoutFlag"] = "Y"
            rows.extend(day_rows)

        for lot_id in finished:
            lots.pop(lot_id, None)

    return pd.DataFrame(rows)


# ----------------------------------------------------------------------------- checks

def check_batch(name, month, mfg, shp, wh, mfg_all, shp_all, wh_base):
    errors = []
    if mfg["ManufacturingOrderID"].duplicated().any() or mfg["ManufacturingOrderID"].isin(mfg_all["ManufacturingOrderID"]).any():
        errors.append("02: duplicate or already-used ManufacturingOrderID")
    if mfg["ProductionBatchID"].isin(mfg_all["ProductionBatchID"]).any():
        errors.append("02: ProductionBatchID already used")
    if not shp["ManufacturingOrderID"].isin(mfg["ManufacturingOrderID"]).all():
        errors.append("03: shipment line points to an unknown manufacturing order")
    if shp["ShipmentID"].isin(shp_all["ShipmentID"]).any() or shp["ShipmentID"].duplicated().any():
        errors.append("03: duplicate or already-used ShipmentID")
    if not shp["SSCC18"].astype(str).str.fullmatch(r"\d{18}").all():
        errors.append("03: SSCC18 is not 18 digits")
    if wh.empty:
        errors.append("04: no snapshot rows were generated")
        return errors
    keys_all = set(zip(pd.concat([shp_all, shp])["ShipmentID"], pd.concat([shp_all, shp])["ShipmentLineNumber"].astype(str)))
    if not all(k in keys_all for k in zip(wh["InboundShipmentID"], wh["InboundShipmentLineNumber"].astype(str))):
        errors.append("04: lot points to an unknown shipment line")
    if wh["InventorySnapshotID"].duplicated().any() or wh["InventorySnapshotID"].isin(wh_base["InventorySnapshotID"]).any():
        errors.append("04: duplicate or already-used InventorySnapshotID")
    if wh.duplicated(["WarehouseLotID", "SnapshotDate"]).any():
        errors.append("04: a lot has two rows on the same day")
    if not wh["SnapshotDate"].str.startswith(month).all():
        errors.append("04: SnapshotDate outside the refresh month")
    q = {c: num(wh[c]).fillna(0) for c in ["OpeningQuantityPacks", "ReceivedQuantityPacks", "DamagedQuantityPacks",
                                           "ShippedQuantityPacks", "TransferInQuantityPacks", "TransferOutQuantityPacks",
                                           "ExpiredQuantityPacks", "AdjustmentQuantityPacks", "ClosingQuantityPacks",
                                           "AvailableQuantityPacks", "ReservedQuantityPacks"]}
    balance = (q["OpeningQuantityPacks"] + q["ReceivedQuantityPacks"] - q["DamagedQuantityPacks"]
               - q["ShippedQuantityPacks"] + q["TransferInQuantityPacks"] - q["TransferOutQuantityPacks"]
               - q["ExpiredQuantityPacks"] + q["AdjustmentQuantityPacks"] - q["ClosingQuantityPacks"])
    if (balance != 0).any():
        errors.append(f"04: {int((balance != 0).sum())} rows break the quantity balance")
    if any((v < 0).any() for c, v in q.items() if c != "AdjustmentQuantityPacks"):
        errors.append("04: negative quantity found")
    return [f"[{name}] {e}" for e in errors]


# ----------------------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description="Generate Phase 2 refresh batches for files 02, 03, 04")
    ap.add_argument("--data-dir", type=Path, default=DATA_DIR)
    a = ap.parse_args()

    print("Reading baseline files 02, 03, 04 ...")
    mfg_base = pd.read_csv(a.data_dir / F_MFG, dtype=str, keep_default_na=False, na_values=[""])
    shp_base = pd.read_csv(a.data_dir / F_SHP, dtype=str, keep_default_na=False, na_values=[""])
    wh_base = pd.read_csv(a.data_dir / F_WH, dtype=str, keep_default_na=False, na_values=[""])

    rng = np.random.default_rng(BATCHES[0]["seed"])
    prof = Profile(mfg_base, shp_base, wh_base, rng)
    ids = IdFactory(mfg_base, shp_base, wh_base)
    lots = lots_from_baseline(wh_base)
    print(f"baseline ends {prof.baseline_end.date()} with {len(lots)} lots in stock; "
          f"near-expiry threshold learned = {prof.near_expiry_days} days")

    mfg_all, shp_all = mfg_base.copy(), shp_base.copy()
    lot_keys = set(zip(wh_base["InboundShipmentID"], wh_base["InboundShipmentLineNumber"].astype(str)))
    prev_end = prof.baseline_end
    stats, problems = [], []

    for cfg in BATCHES:
        rng_b = np.random.default_rng(cfg["seed"])
        prof.rng = rng_b
        out_dir = a.data_dir / cfg["name"]
        out_dir.mkdir(parents=True, exist_ok=True)
        month_end = pd.Timestamp(cfg["month"] + "-01") + pd.offsets.MonthEnd(0)

        mfg_new, shp_new = make_manufacturing(cfg, mfg_base, shp_base, ids, rng_b)
        mfg_seen = pd.concat([mfg_all, mfg_new], ignore_index=True)
        shp_seen = pd.concat([shp_all, shp_new], ignore_index=True)

        # shipment lines delivered this month that do not have a lot yet
        delivered = pd.to_datetime(shp_seen["ActualDeliveryDate"], errors="coerce")
        no_lot = pd.Series([k not in lot_keys for k in zip(shp_seen["ShipmentID"], shp_seen["ShipmentLineNumber"].astype(str))],
                           index=shp_seen.index)
        pending = shp_seen[(delivered > prev_end) & (delivered <= month_end) & no_lot
                           & (num(shp_seen["ReceivedQuantityPacks"]).fillna(0) > 0)].copy()
        expiry = mfg_seen.drop_duplicates("ProductionBatchID").set_index("ProductionBatchID")["ExpiryDate"]
        pending["_expiry"] = pd.to_datetime(pending["ProductionBatchID"].map(expiry))
        pending = pending[pending["_expiry"].notna()]

        wh_new = simulate_month(cfg, lots, pending, prof, ids, rng_b)
        missing = [c for c in wh_base.columns if c not in wh_new.columns]
        if missing and not wh_new.empty:
            problems.append(f"[{cfg['name']}] 04: generator does not fill columns {missing}")
        wh_new = wh_new.reindex(columns=wh_base.columns)

        problems += check_batch(cfg["name"], cfg["month"], mfg_new, shp_new, wh_new, mfg_all, shp_all, wh_base)

        mfg_new.to_csv(out_dir / F_MFG, index=False)
        shp_new.to_csv(out_dir / F_SHP, index=False)
        wh_new.to_csv(out_dir / F_WH, index=False)

        lot_keys |= set(zip(wh_new["InboundShipmentID"], wh_new["InboundShipmentLineNumber"].astype(str)))
        mfg_all, shp_all = mfg_seen, shp_seen
        prev_end = month_end

        stats.append({
            "batch": cfg["name"], "month": cfg["month"],
            "rows_02_manufacturing": len(mfg_new), "rows_03_shipment_lines": len(shp_new),
            "rows_04_snapshots": len(wh_new), "new_lots_received": int((wh_new["WarehouseActivityStatus"] == "Receive and putaway").sum()),
            "lots_in_stock_at_month_end": len(lots),
            "stockout_rows": int((wh_new["StockoutFlag"] == "Y").sum()),
            "fefo_noncompliant_rows": int((wh_new["FEFOComplianceFlag"] == "N").sum()),
            "near_expiry_rows": int((wh_new["NearExpiryFlag"] == "Y").sum()),
            "expired_rows": int((wh_new["InventoryStatus"] == "Expired").sum()),
            "packs_shipped": int(num(wh_new["ShippedQuantityPacks"]).fillna(0).sum()),
        })
        print(f"[{cfg['name']}] -> {out_dir}")

    stats_df = pd.DataFrame(stats)
    stats_df.to_csv(a.data_dir / "phase2_generation_stats.csv", index=False)
    print("\n" + stats_df.T.to_string(header=False))

    if problems:
        print("\nCHECKS FAILED:")
        for p in problems:
            print("  " + p)
        return 1
    print("\nAll checks passed. Files are ready for staging (append mode).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
