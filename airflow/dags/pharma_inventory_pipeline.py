"""
pharma_inventory_pipeline.py  -  Airflow 3.x DAG
Phase 2: Inventory, Expiry & Replenishment Data Mart (source files 02, 03, 04)

Trigger it with the parameter `batch`:
  initial   reload the baseline files into staging (replace) and rebuild; the warehouse result does not change
  refresh1  append the January 2026 batch   (data/refresh1)
  refresh2  append the February 2026 batch  (data/refresh2)

Tasks (each one is a separate script, so a failed step can be retried on its own):
  1. generate_batches   oversample files 02/03/04 into data/refresh1 + data/refresh2 (fixed seeds: same files every run)
  2. load_staging       CSV -> Postgres staging (stg_manufacturing, stg_delivery, stg_warehouse); a batch already
                        loaded is skipped, so a retry never duplicates rows
  3. validate_staging   24 data-quality checks on the rows of this batch; any ERROR stops the run here
  4. build_star         staging -> DuckDB star schema (5 new dims, 3 facts) with reconciliation checks
  5. build_metrics      pre-aggregated summary tables (stock status, expiry risk, FEFO)
  6. export_bi          DuckDB -> bi_exports CSVs (Power BI) + Postgres star schema (Superset, partitioned by month)
  7. create_index       DuckDB indexes on the join / filter columns of the dashboard queries
  8. run_query_layer    runs scripts/inventory_queries/q*.sql 3x each, logs ms / rows / errors to
                        query_metrics_inventory (Postgres) + bi_exports/QueryMetricsInventory.csv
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
# Values already set in the container environment win; otherwise the compose service defaults are used.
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
    "python -I load_staging.py --set inventory --mode replace --batch-id initial"
    "{% else %}"
    "python -I load_staging.py --set inventory --mode append --batch-id " + BATCH
    + " --data-dir " + PROJECT + "/data/" + BATCH
    + "{% endif %}"
)

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="pharma_inventory_pipeline",
    description="Phase 2 inventory, expiry & replenishment mart: generate -> stage -> validate -> star -> metrics -> BI",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "batch": Param("refresh1", type="string", enum=["initial", "refresh1", "refresh2"],
                       description="Which data batch to load: initial (baseline reload), refresh1 (Jan 2026), "
                                   "refresh2 (Feb 2026)"),
    },
    tags=["pharma", "inventory", "phase2", "dwh"],
    doc_md=__doc__,
) as dag:

    def task(task_id, command):
        return BashOperator(task_id=task_id, bash_command=CD + command, env=PG_ENV, append_env=True)

    generate_batches = task("generate_batches", "python -I generate_inventory_batches.py")
    load_staging = task("load_staging", LOAD_CMD)
    validate_staging = task("validate_staging", "python -I validate_inventory_staging.py --batch-id " + BATCH)
    build_star = task("build_star", "python -I build_inventory_mart.py")
    build_metrics = task("build_metrics", "python -I build_inventory_metrics.py")
    export_bi = task("export_bi", "python -I export_inventory.py")
    create_index = task("create_index", "python -I create_inventory_index.py")
    run_query_layer = task("run_query_layer", "python -I time_inventory_queries.py --batch " + BATCH)
    export_pipeline_metrics = task("export_pipeline_metrics", "python -I export_pipeline_metrics.py --batch " + BATCH)

    (generate_batches >> load_staging >> validate_staging >> build_star >> build_metrics >> export_bi
     >> create_index >> run_query_layer >> export_pipeline_metrics)
