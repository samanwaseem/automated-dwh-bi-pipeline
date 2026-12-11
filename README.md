# Phase 3: End-to-End Traceability & Cold Chain Performance Data Mart

> Milestone 4 of the Automated DWH & BI Pipeline for Pharmaceutical Supply Chain Intelligence

## Group Members
- Saman Waseem 29258
- Zara Asim 29262

## Video Demo
- Phase 3, Milestone 4: *(link here)*

## How To Run

### Prerequisites
* **Docker Desktop** installed and running (minimum 4 GB RAM and 5 GB free disk space).
* **Python 3.10+** with `psycopg2-binary`, `duckdb`, and `pandas` installed.
* **Phase 1 and Phase 2 already built** — the cold chain mart depends on conformed dimensions `DimDate` and `DimWarehouse` created by earlier phases.
* Clone or extract this repository into a **local folder** (avoid OneDrive, Google Drive, or iCloud folders to prevent Docker file-locking issues).

---

### Step 1: Clone the Repository
```bash
git clone https://github.com/samanwaseem/automated-dwh-bi-pipeline
cd automated-dwh-bi-pipeline
git checkout Phase-3
```

### Step 2: Add the Raw CSV Files
Place all 7 CSV files in the `data/` folder. Phase 3 requires file 07, but files 01–06 are needed for Phase 1 and Phase 2 builds (prerequisites).

```text
automated-dwh-bi-pipeline/
└── data/
    ├── 01_master_data.csv              (Phase 1)
    ├── 02_manufacturing_data.csv       (Phase 2)
    ├── 03_manufacturer_delivery_data.csv (Phase 2)
    ├── 04_warehouse_data.csv           (Phase 2)
    ├── 05_pharmacy_sales_data.csv      (Phase 1)
    ├── 06_hospital_demand_data.csv     (Phase 1)
    └── 07_iot_streaming_data.csv       (Phase 3 — 293,425 rows, 30 columns)
```

### Step 3: Install Python Dependencies
```bash
pip install psycopg2-binary duckdb pandas
```

### Step 4: Create `airflow/.env`

**Windows (PowerShell):**
```powershell
cd airflow
$fernet = python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
@"
AIRFLOW_UID=50000
FERNET_KEY=$fernet
"@ | Set-Content -Path .env -Encoding utf8
```

**macOS / Linux (Bash):**
```bash
cd airflow
FERNET_KEY=$(python3 -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())")
printf "AIRFLOW_UID=50000\nFERNET_KEY=%s\n" "$FERNET_KEY" > .env
```

### Step 5: Start the Docker Stack
From inside the `airflow/` directory:
```bash
docker compose up -d
```
Wait 1–2 minutes for initialization to finish, then confirm all containers show `Up` / `Healthy`:
```bash
docker ps
```

### Step 6: Install Dependencies in Airflow Worker
```bash
docker exec -it --user airflow airflow-airflow-worker-1 python -m pip install psycopg2-binary duckdb pandas
```

### Step 7: Build Phase 1 and Phase 2 First (Enterprise DWH)
Phase 3 shares conformed dimensions with earlier phases. Build them in order:

```bash
# Phase 1: Sales & Demand Intelligence
python scripts/load_staging.py --set sdi
python scripts/build_star_schema.py

# Phase 2: Inventory, Expiry & Replenishment
python scripts/load_staging.py --set inventory
python scripts/build_inventory_mart.py
```

After this, `scripts/warehouse.duckdb` will contain `DimDate` and `DimWarehouse` (shared across all phases).

### Step 8: Run Phase 3 — Initial (Baseline) Load
```bash
python scripts/load_coldchain_staging.py
python scripts/validate_coldchain_staging.py
python scripts/build_coldchain_mart.py
python scripts/export_coldchain.py --csv-only
```

### Step 9: Generate Refresh Batches
```bash
python scripts/generate_coldchain_batches.py
```
This creates two folders with new IoT data:
```text
data/
├── refresh1/
│   └── 07_iot_streaming_data.csv    (8,622 rows — Jan 2026)
└── refresh2/
    └── 07_iot_streaming_data.csv    (8,650 rows — Feb 2026)
```

### Step 10: Run Refresh 1 (January 2026)
```bash
python scripts/load_coldchain_staging.py --mode append --batch-id refresh1 --data-dir data/refresh1
python scripts/validate_coldchain_staging.py --batch-id refresh1
python scripts/build_coldchain_mart.py
python scripts/export_coldchain.py --csv-only
```

### Step 11: Run Refresh 2 (February 2026)
```bash
python scripts/load_coldchain_staging.py --mode append --batch-id refresh2 --data-dir data/refresh2
python scripts/validate_coldchain_staging.py --batch-id refresh2
python scripts/build_coldchain_mart.py
python scripts/export_coldchain.py --csv-only
```

### Step 12: Run via Airflow (Orchestrated)
1. Open **`http://localhost:8081`** in your browser.
2. Log in with **Username:** `airflow` / **Password:** `airflow`.
3. On the **DAGs** page, find **`pharma_coldchain_pipeline`**.
4. Click **Trigger DAG** and set the `batch` parameter:
   * **`initial`** — baseline load (first run)
   * **`refresh1`** — January 2026 incremental batch
   * **`refresh2`** — February 2026 incremental batch
5. Click **Trigger** and wait for all 6 tasks to turn **dark green** in the Grid view.
6. Repeat for `refresh1` and `refresh2`.

### Step 13: Verify the Output

**Check staging validation (0 FAIL expected):**
```bash
python scripts/validate_coldchain_staging.py --batch-id refresh2
```

**Check DuckDB table row counts:**
```bash
python -c "import duckdb; con=duckdb.connect('scripts/warehouse.duckdb', read_only=True); [print(t[0], con.execute(f'SELECT COUNT(*) FROM {t[0]}').fetchone()[0]) for t in con.execute('SHOW TABLES').fetchall()]"
```

**Expected final row counts after all refreshes:**

| Table | Rows |
|-------|------|
| DimDate | 2,197 |
| DimWarehouse | 6 |
| DimTime | 1,440 |
| DimDevice | 891 |
| DimStorageZone | 24 |
| DimTelemetryProfile | 16 |
| FactIoTTelemetry | 310,697 |
| FactHourlyThermalExposure | 310,697 |

**Check exported CSVs:**
```bash
dir bi_exports\
```
Should contain 6 files: `DimTime.csv`, `DimDevice.csv`, `DimStorageZone.csv`, `DimTelemetryProfile.csv`, `FactIoTTelemetry.csv`, `FactHourlyThermalExposure.csv`.

### Step 14: Stop the Stack When Finished
From inside the `airflow/` directory:
```bash
# Stop containers (keeps database data)
docker compose down

# Stop containers and wipe all volumes for a clean reset
docker compose down -v
```

---

## Phase 3 Scripts

| Script | Description |
|--------|-------------|
| `load_coldchain_staging.py` | Loads `07_iot_streaming_data.csv` into Postgres `stg_iot` (all columns as TEXT) |
| `validate_coldchain_staging.py` | Runs 38 data quality checks (nulls, ranges, formats, referential integrity) |
| `build_coldchain_mart.py` | Transforms staging into DuckDB star schema (4 dims + 2 facts) in a single transaction |
| `export_coldchain.py` | Exports DuckDB tables to CSV (`bi_exports/`) and optionally to Postgres |
| `generate_coldchain_batches.py` | Generates refresh1 and refresh2 CSV batches using fixed random seeds |
| `coldchain_observability.py` | Captures load metrics, storage metrics, and query benchmarks into DuckDB |
| `q4_excursion_rate_by_zone.sql` | Benchmark query: excursion rate by zone × warehouse (~15 ms) |
| `q5_hourly_thermal_trend.sql` | Benchmark query: hourly temperature/humidity trend (~130 ms) |
| `q6_device_health.sql` | Benchmark query: device health summary by type (~16 ms) |
| `setup_coldchain_dashboards.py` | Superset dashboard setup utility (optional, one-time) |
| `pharma_coldchain_pipeline.py` | Airflow 3.x DAG with 6 tasks and parameterized batch selection |

## Airflow Pipeline Flow

```
generate_batches → load_staging → validate_staging → build_coldchain → export_bi → observability
```

## Observability

The pipeline captures 3 categories of operational metrics into DuckDB:

| Table | Metrics |
|-------|---------|
| ColdChainLoadMetrics | Batch ID, rows loaded, duration, timestamps |
| ColdChainStorageMetrics | Table sizes, row counts (Postgres + DuckDB) |
| ColdChainQueryMetrics | Query runtimes (median/avg/min/max), row counts |

## Star Schema Design

**Conformed Dimensions (shared with Phase 1 & 2):**
- `DimDate` — calendar dimension extended with Phase 3 date range
- `DimWarehouse` — 6 warehouses (created by Phase 2)

**New Dimensions:**
- `DimTime` — 1,440 rows, one per minute of day (HH:MM grain)
- `DimDevice` — 891 IoT sensors with device type, firmware, calibration metadata
- `DimStorageZone` — 24 storage zones with SCD Type 2 for threshold audit trail
- `DimTelemetryProfile` — 16-row junk dimension combining 5 boolean breach/event flags

**Fact Tables:**
- `FactIoTTelemetry` — transactional grain, one row per sensor reading
- `FactHourlyThermalExposure` — periodic aggregate, one row per hour/device/asset/zone
