"""
pharma_coldchain_pipeline.py  -  Airflow 3.x DAG
Phase 3: End-to-End Traceability & Cold Chain Performance Data Mart (source file 07)

Trigger it with the parameter `batch`:
  initial   reload the baseline file into staging (replace) and rebuild; the warehouse result does not change
  refresh1  append the January 2026 IoT batch    (data/refresh1)
  refresh2  append the February 2026 IoT batch   (data/refresh2)

Tasks (each one is a separate script, so a failed step can be retried on its own):
  1. generate_batches   oversample file 07 into data/refresh1 + data/refresh2 (fixed seeds: same files every run)
  2. load_staging       CSV -> Postgres staging (stg_iot); a batch already loaded is skipped (idempotent)
  3. validate_staging   25+ data-quality checks on the rows of this batch; any ERROR stops the run here
  4. build_coldchain    staging -> DuckDB star schema (DimTime, DimDevice, DimStorageZone SCD2,
                        DimTelemetryProfile junk, FactIoTTelemetry, FactHourlyThermalExposure)
  5. export_bi          DuckDB -> bi_exports CSVs (Power BI) + Postgres star schema (Superset)
  6. observability      capture load_metrics, storage sizes, query benchmarks -> DuckDB + Postgres (Dashboard 3)
"""

import os
from datetime import datetime, timedelta

try:                                     # Airflow 3
    from airflow.sdk import DAG, Param
except ImportError:                      # Airflow 2 fallback
    from airflow import DAG
    from airflow.models.param import Param
try:
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:
    from airflow.operators.bash import BashOperator

PROJECT = "/opt/airflow/project"
SCRIPTS = f"{PROJECT}/scripts"
CD = f"cd {SCRIPTS} && "

# Connection to the staging Postgres as seen from inside the Airflow containers.
PG_ENV = {
    "PGHOST": os.getenv("PGHOST", "staging-db"),
    "PGPORT": os.getenv("PGPORT", "5432"),
    "PGUSER": os.getenv("PGUSER", "dwh_user"),
    "PGPASSWORD": os.getenv("PGPASSWORD", "dwh_pass"),
    "PGDATABASE": os.getenv("PGDATABASE", "staging"),
}

BATCH = "{{ params.batch }}"
LOAD_CMD = (
    "{% if params.batch == 'initial' %}"
    "python -I load_coldchain_staging.py --mode replace --batch-id initial"
    "{% else %}"
    "python -I load_coldchain_staging.py --mode append --batch-id " + BATCH
    + " --data-dir " + PROJECT + "/data/" + BATCH
    + "{% endif %}"
)

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="pharma_coldchain_pipeline",
    description="Phase 3 cold chain & traceability mart: generate -> stage -> validate -> star -> BI",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "batch": Param("refresh1", type="string", enum=["initial", "refresh1", "refresh2"],
                       description="Which data batch to load: initial (baseline reload), "
                                   "refresh1 (Jan 2026), refresh2 (Feb 2026)"),
    },
    tags=["pharma", "coldchain", "phase3", "dwh", "iot"],
    doc_md=__doc__,
) as dag:

    def task(task_id, command):
        return BashOperator(task_id=task_id, bash_command=CD + command, env=PG_ENV, append_env=True)

    generate_batches = task("generate_batches", "python -I generate_coldchain_batches.py")
    load_staging = task("load_staging", LOAD_CMD)
    validate_staging = task("validate_staging", "python -I validate_coldchain_staging.py --batch-id " + BATCH)
    build_coldchain = task("build_coldchain", "python -I build_coldchain_mart.py")
    export_bi = task("export_bi", "python -I export_coldchain.py")
    observability = task("observability", "python -I coldchain_observability.py")

    generate_batches >> load_staging >> validate_staging >> build_coldchain >> export_bi >> observability
