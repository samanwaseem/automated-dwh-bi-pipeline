from datetime import datetime, timedelta
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PROJECT_ROOT = "/opt/airflow/project"

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
    "sla": timedelta(minutes=10),
}

with DAG(
    dag_id="pharma_enterprise_master",
    default_args=default_args,
    description="Phase 4 Enterprise Fact Constellation orchestration, refresh simulation, SLA check, and BI export",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["phase4", "constellation", "inventory", "cold-chain"],
    params={
        "mode": Param("append", type="string", enum=["replace", "append"]),
        "batch_id": Param("refresh1", type="string"),
        "rows": Param(250, type="integer", minimum=1),
        "db_path": Param(f"{PROJECT_ROOT}/scripts/warehouse.duckdb", type="string"),
        "export_dir": Param(f"{PROJECT_ROOT}/bi_exports", type="string"),
    },
) as dag:

    run_constellation = BashOperator(
        task_id="build_or_refresh_constellation",
        bash_command=(
            "set -e && "
            "if [ '{{ params.mode }}' = 'replace' ]; then "
            "  python3 {{ params.db_path | replace('scripts/warehouse.duckdb', 'phase4/build_constellation.py') }} "
            "    --db '{{ params.db_path }}' --export-dir '{{ params.export_dir }}' "
            "    --mode replace --batch-id '{{ params.batch_id }}'; "
            "else "
            "  python3 {{ params.db_path | replace('scripts/warehouse.duckdb', 'phase4/simulate_refresh.py') }} "
            "    --db '{{ params.db_path }}' --export-dir '{{ params.export_dir }}' "
            "    --batch-id '{{ params.batch_id }}' --rows {{ params.rows }}; "
            "fi"
        ),
    )

    check_sla_and_observability = BashOperator(
        task_id="check_sla_and_observability",
        bash_command=(
            "python3 {{ params.db_path | replace('scripts/warehouse.duckdb', 'phase4/observability_and_sla.py') }} "
            "--db '{{ params.db_path }}' --export-dir '{{ params.export_dir }}' "
            "--batch-id '{{ params.batch_id }}' --min-rows 1"
        ),
    )

    run_constellation >> check_sla_and_observability
