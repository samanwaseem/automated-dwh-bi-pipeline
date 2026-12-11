#!/usr/bin/env python3
"""
generate_phase3_batches.py  -  IoT micro-batch oversampling for file 07

Writes two refresh batches:
  data/refresh1/07_iot_streaming_data.csv   (Jan 2026)
  data/refresh2/07_iot_streaming_data.csv   (Feb 2026)

How the new data is made (all rows are NEW, nothing in the baseline is changed):
  For each refresh month, the script uses the same month one year earlier as a template.
  Each template row is copied with:
    * New SensorReadingID (continuing from the max in the baseline)
    * All timestamps shifted forward by exactly one year
    * EventSequenceNumber continuing from the max per device
    * TemperatureC and RelativeHumidityPct jittered ±5%
    * Breach flags recalculated based on the jittered readings vs thresholds
    * New DataLatencySeconds sampled from the baseline distribution
    * BatteryLevelPct reduced by 5-15% (aging sensors)

Run (from the project root):
  python scripts/generate_phase3_batches.py
It also writes data/phase3_generation_stats.csv (row counts per batch) for the report.
Running again writes exactly the same files (fixed seeds).
"""

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"

BATCHES = [
    {"name": "refresh1", "month": "2026-01", "template_month": "2025-01", "seed": 3301},
    {"name": "refresh2", "month": "2026-02", "template_month": "2025-02", "seed": 4402},
]
FILE_IOT = "07_iot_streaming_data.csv"

DATE_COLS = ["EventTimestampUTC", "IngestionTimestampUTC"]


def shift_timestamp(value, days):
    """Shift an ISO timestamp string by a fixed number of days."""
    ts = pd.to_datetime(value, errors="coerce", utc=True)
    if pd.isna(ts):
        return ""
    return (ts + pd.Timedelta(days=int(days))).strftime("%Y-%m-%dT%H:%M:%SZ")


def num(s):
    return pd.to_numeric(s, errors="coerce")


def fmt_num(x, places=2):
    if x is None or pd.isna(x):
        return ""
    return f"{round(float(x), places):.{places}f}"


def recalc_breach(row):
    """Recalculate breach flags from jittered readings vs thresholds."""
    temp = num(row["TemperatureC"])
    hum = num(row["RelativeHumidityPct"])
    tmin = num(row["StorageMinTempC"])
    tmax = num(row["StorageMaxTempC"])
    hmax = num(row["MaxHumidityPct"])

    temp_breach = "N"
    hum_breach = "N"
    if pd.notna(temp) and pd.notna(tmin) and pd.notna(tmax):
        if temp < tmin or temp > tmax:
            temp_breach = "Y"

    if pd.notna(hum) and pd.notna(hmax):
        if hum > hmax:
            hum_breach = "Y"

    threshold_breach = "Y" if temp_breach == "Y" or hum_breach == "Y" else "N"

    # Alert severity based on breach (matches baseline: Normal/Warning/Critical)
    if threshold_breach == "N":
        severity = "Normal"
    elif temp_breach == "Y" and hum_breach == "Y":
        severity = "Critical"
    else:
        severity = "Warning"

    return temp_breach, hum_breach, threshold_breach, severity


def generate_batch(cfg, baseline, rng, id_counter, seq_counters, latency_pool):
    """Generate one month of IoT readings from templates."""
    month_start = pd.Timestamp(cfg["template_month"] + "-01", tz="UTC")
    month_end = month_start + pd.offsets.MonthEnd(0) + pd.Timedelta(hours=23, minutes=59, seconds=59)

    ts = pd.to_datetime(baseline["EventTimestampUTC"], errors="coerce", utc=True)
    templates = baseline[(ts >= month_start) & (ts <= month_end)].copy()

    if templates.empty:
        # fallback: use the last month of baseline data
        last_month = ts.max().to_period("M").to_timestamp(tz="UTC")
        templates = baseline[(ts >= last_month)].copy()

    # calculate days to shift (template month -> target month)
    target_start = pd.Timestamp(cfg["month"] + "-01", tz="UTC")
    offset_days = (target_start - month_start).days

    rows = []
    for _, t in templates.iterrows():
        r = t.copy()

        # new SensorReadingID
        id_counter[0] += 1
        r["SensorReadingID"] = f"IOTR-{id_counter[0]:010d}"

        # shift timestamps
        for col in DATE_COLS:
            if str(t[col]).strip():
                r[col] = shift_timestamp(t[col], offset_days)

        # increment sequence number per device
        dev = str(t["DeviceID"]).strip()
        seq_counters[dev] = seq_counters.get(dev, 0) + 1
        r["EventSequenceNumber"] = str(seq_counters[dev])

        # jitter temperature ±5%
        temp = num(t["TemperatureC"])
        if pd.notna(temp):
            jitter = rng.uniform(-0.05, 0.05)
            r["TemperatureC"] = fmt_num(temp * (1 + jitter), 2)

        # jitter humidity ±3%
        hum = num(t["RelativeHumidityPct"])
        if pd.notna(hum):
            jitter = rng.uniform(-0.03, 0.03)
            r["RelativeHumidityPct"] = fmt_num(min(100.0, max(0.0, hum * (1 + jitter))), 2)

        # recalculate breach flags from jittered values
        tb, hb, thb, sev = recalc_breach(r)
        r["TemperatureBreachFlag"] = tb
        r["HumidityBreachFlag"] = hb
        r["ThresholdBreachFlag"] = thb
        r["AlertSeverity"] = sev

        # battery aging: reduce by 5-15%
        batt = num(t["BatteryLevelPct"])
        if pd.notna(batt):
            r["BatteryLevelPct"] = fmt_num(max(5.0, batt * rng.uniform(0.85, 0.95)), 2)

        # sample new latency from baseline distribution
        r["DataLatencySeconds"] = str(int(rng.choice(latency_pool)))

        # shock jitter
        shock = num(t["ShockG"])
        if pd.notna(shock) and shock > 0:
            r["ShockG"] = fmt_num(shock * rng.uniform(0.8, 1.2), 3)

        # signal strength jitter ±5 dBm
        sig = num(t["SignalStrengthDbm"])
        if pd.notna(sig):
            r["SignalStrengthDbm"] = str(int(sig + rng.integers(-5, 6)))

        # reading quality: keep same distribution
        # door open and late arrival: keep same
        rows.append(r)

    return pd.DataFrame(rows, columns=baseline.columns).reset_index(drop=True)


def check_batch(name, month, batch, baseline):
    """Validation checks on generated batch."""
    errors = []

    if batch.empty:
        errors.append("no rows generated")
        return [f"[{name}] {e}" for e in errors]

    # unique IDs
    if batch["SensorReadingID"].duplicated().any():
        errors.append("duplicate SensorReadingID in batch")
    if batch["SensorReadingID"].isin(baseline["SensorReadingID"]).any():
        errors.append("SensorReadingID overlap with baseline")

    # all timestamps in target month
    ts = pd.to_datetime(batch["EventTimestampUTC"], errors="coerce", utc=True)
    if not ts.dt.strftime("%Y-%m").eq(month).all():
        bad = (~ts.dt.strftime("%Y-%m").eq(month)).sum()
        errors.append(f"{bad} rows have EventTimestamp outside {month}")

    # breach flag consistency
    for _, r in batch.head(100).iterrows():
        temp = num(r["TemperatureC"])
        tmin = num(r["StorageMinTempC"])
        tmax = num(r["StorageMaxTempC"])
        if pd.notna(temp) and pd.notna(tmin) and pd.notna(tmax):
            expected = "Y" if (temp < tmin or temp > tmax) else "N"
            if r["TemperatureBreachFlag"] != expected:
                errors.append("TemperatureBreachFlag inconsistent with recalculated value")
                break

    return [f"[{name}] {e}" for e in errors]


def main():
    ap = argparse.ArgumentParser(description="Generate Phase 3 refresh batches for file 07 (IoT)")
    ap.add_argument("--data-dir", type=Path, default=DATA_DIR)
    a = ap.parse_args()

    print("Reading baseline file 07_iot_streaming_data.csv ...")
    baseline = pd.read_csv(a.data_dir / FILE_IOT, dtype=str, keep_default_na=False, na_values=[""])

    print(f"  {len(baseline):,} baseline rows")

    # max SensorReadingID (IOTR-XXXXXXXXXX pattern)
    max_id = baseline["SensorReadingID"].str.extract(r"(\d+)$")[0].dropna().astype(int).max()
    id_counter = [int(max_id)]

    # max sequence per device
    seq_counters = {}
    for dev, group in baseline.groupby("DeviceID"):
        seq_counters[str(dev).strip()] = int(num(group["EventSequenceNumber"]).max())

    # latency pool for sampling
    latency_vals = num(baseline["DataLatencySeconds"]).dropna()
    latency_pool = latency_vals[latency_vals > 0].values
    if len(latency_pool) == 0:
        latency_pool = np.array([30, 45, 60, 90, 120])

    stats, problems = [], []

    for cfg in BATCHES:
        rng = np.random.default_rng(cfg["seed"])
        out_dir = a.data_dir / cfg["name"]
        out_dir.mkdir(parents=True, exist_ok=True)

        batch = generate_batch(cfg, baseline, rng, id_counter, seq_counters, latency_pool)

        problems += check_batch(cfg["name"], cfg["month"], batch, baseline)

        batch.to_csv(out_dir / FILE_IOT, index=False)

        # stats
        ts = pd.to_datetime(batch["EventTimestampUTC"], errors="coerce", utc=True)
        stats.append({
            "batch": cfg["name"],
            "month": cfg["month"],
            "rows_07_iot": len(batch),
            "unique_devices": batch["DeviceID"].nunique(),
            "warehouse_zone_rows": int((batch["AssetType"] == "WarehouseZone").sum()),
            "shipment_rows": int((batch["AssetType"] == "Shipment").sum()),
            "temp_breach_rows": int((batch["TemperatureBreachFlag"] == "Y").sum()),
            "humidity_breach_rows": int((batch["HumidityBreachFlag"] == "Y").sum()),
            "critical_alerts": int((batch["AlertSeverity"] == "Critical").sum()),
            "timestamp_min": str(ts.min()),
            "timestamp_max": str(ts.max()),
        })
        print(f"[{cfg['name']}] {len(batch):,} rows -> {out_dir / FILE_IOT}")

    stats_df = pd.DataFrame(stats)
    stats_df.to_csv(a.data_dir / "phase3_generation_stats.csv", index=False)
    print("\n" + stats_df.T.to_string(header=False))

    if problems:
        print("\nCHECKS FAILED:")
        for p in problems:
            print("  " + p)
        return 1

    print("\nAll checks passed. Refresh files ready for staging (append mode).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
