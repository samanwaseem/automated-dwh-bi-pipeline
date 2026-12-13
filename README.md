# Phase 4: Enterprise Fact Constellation & 360° Inventory Intelligence
Bonus Phase of the Automated DWH & BI Pipeline for Pharmaceutical Supply Chain Intelligence

## Group Members
- Saman Waseem 29258
- Zara Asim 29262

## Video Demo
- Phase 4: *(link here)*

## How To Run

### Prerequisites
- **Docker Desktop** installed and running (minimum 4 GB RAM and 5 GB free disk space).
- **Python 3.10+** with `psycopg2-binary`, `duckdb`, and `pandas` installed.
- **Phase 1, Phase 2, and Phase 3 marts available** — the enterprise fact constellation unifies sales/demand, inventory/expiry/replenishment, and cold-chain traceability across shared conformed dimensions.
- Clone or extract this repository into a **local folder** (avoid OneDrive, Google Drive, or iCloud folders to prevent Docker file-locking issues).

---

### Step 1: Clone the Repository
```bash
git clone https://github.com/samanwaseem/automated-dwh-bi-pipeline
cd automated-dwh-bi-pipeline
git checkout Phase-4
```

### Step 2: Add All 7 Raw CSV Files
Place all 7 domain CSV files in the `data/` folder so the constellation can unify demand, inventory/replenishment, and cold-chain telemetry.

```text
automated-dwh-bi-pipeline/
└── data/
    ├── 01_master_data.csv
    ├── 02_manufacturing_data.csv
    ├── 03_manufacturer_delivery_data.csv
    ├── 04_warehouse_data.csv
    ├── 05_pharmacy_sales_data.csv
    ├── 06_hospital_demand_data.csv
    └── 07_iot_streaming_data.csv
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

### Step 7: Build Upstream Marts First (Phases 1–3)
Ensure the individual domain marts and conformed dimensions are populated in `scripts/warehouse.duckdb`:

```bash
# Phase 1: Sales & Demand Intelligence
python scripts/load_staging.py --set sdi
python scripts/build_star_schema.py

# Phase 2: Inventory, Expiry & Replenishment
python scripts/load_staging.py --set inventory
python scripts/build_inventory_mart.py

# Phase 3: End-to-End Traceability & Cold Chain
python scripts/load_coldchain_staging.py
python scripts/validate_coldchain_staging.py
python scripts/build_coldchain_mart.py
```

### Step 8: Run Phase 4 — Initial Enterprise Constellation Load
```bash
python phase4/enterprise_constellation.py --mode replace --batch-id initial
```

### Step 9: Run 24/7 Simulation & Refresh Batches (`refresh1`, `refresh2`)
Generate or stream multi-domain operational updates across the pipeline and run incremental constellation refreshes:

```bash
# Refresh 1
python phase4/enterprise_constellation.py --mode append --batch-id refresh1 --data-dir data/refresh1

# Refresh 2
python phase4/enterprise_constellation.py --mode append --batch-id refresh2 --data-dir data/refresh2
```

### Step 10: Run via Airflow (Master Orchestration)
1. Open **`http://localhost:8081`** in your browser.
2. Log in with **Username:** `airflow` / **Password:** `airflow`.
3. On the **DAGs** page, unpause **`pharma_enterprise_master`** (and any upstream mart DAGs).
4. Click **Trigger DAG** and set the run parameters:
  - **Mode:** `replace` (first run) or `append` (subsequent refreshes)
  - **Batch name:** `initial`, `refresh1`, or `refresh2`
  - **Folder:** `/opt/airflow/project/data` *(or subfolder for refresh batches)*
5. Click **Trigger** and wait for cross-mart dependency sensors, constellation transformations, SLA/reorder checks, and observability tasks to turn **dark green** in the Grid view.

### Step 11: Verify the Output

**Check DuckDB table row counts:**
```bash
python -c "import duckdb; con=duckdb.connect('scripts/warehouse.duckdb', read_only=True); [print(t[0], con.execute(f'SELECT COUNT(*) FROM {t[0]}').fetchone()[0]) for t in con.execute('SHOW TABLES').fetchall()]"
```

**Check exported BI & observability artifacts:**
```bash
dir bi_exports\
```
Verify updated warehouse tables and `bi_exports/` CSVs (`LoadMetrics.csv`, `StagingChecks.csv`, `StorageMetrics.csv`, `QueryMetricsInventory.csv`, plus constellation/mart exports) reflect the latest batch.

### Step 12: Stop the Stack When Finished
From inside the `airflow/` directory:
```bash
# Stop containers (keeps database data)
docker compose down

# Stop containers and wipe all volumes for a clean reset
docker compose down -v
```

---

## Phase 4 Scripts & DAGs

| Component | Description |
|-----------|-------------|
| `phase4/enterprise_constellation.py` | Builds/refreshes the unified Fact Constellation, SLA checks, and reorder/inventory signals |
| `pharma_enterprise_master` | Master Airflow DAG coordinating cross-mart dependency sensors, constellation build, SLA/retry policies, and BI/observability exports |

## Enterprise Pipeline Flow

```
upstream marts (SDI / Inventory / Cold Chain) → dependency sensors → constellation transform → SLA & reorder logic → BI & observability exports
```

## Observability & SLA Monitoring

The pipeline tracks operational health and query/load performance across staging, warehouse, and BI exports:

| Metric Area | Coverage |
|-------------|----------|
| Load & Ingestion Metrics | Batch ID, source/table name, rows loaded, load duration, timestamps |
| Data Quality & Validation | Staging checks, pass/fail status, severity (`ERROR` / `WARNING`), failed row counts |
| Storage & Query Metrics | Table row counts, storage size (MB), query latency (`duration_ms`), execution status |

## Fact Constellation Design

**Shared Conformed Dimensions:**
- `DimDate` — shared calendar dimension across supply, demand, inventory, and telemetry
- `DimWarehouse` — shared warehouse dimension across inventory snapshots, fulfillment, and storage zones
- `DimMedicine` / `DimBatch` / `DimTime` — shared product, batch, and time dimensions linking domain facts without duplicating attributes

**Unified Fact Constellation:**
- Connects demand/sales, manufacturing/delivery/inventory/expiry, and cold-chain IoT/thermal exposure facts around shared conformed dimensions to support end-to-end inventory and cold-chain risk analysis[cite: 1].
