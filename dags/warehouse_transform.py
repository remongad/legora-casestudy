"""
Warehouse Transform DAG
=======================
The EL->T handoff and the dbt build. Waits for bronze, loads the raw JSONL into
DuckDB, then runs the full dbt project (staging -> intermediate -> marts) with
tests via ``dbt build``.

Task graph:
    wait_for_bronze
        └──▶ load_raw      (JSONL -> DuckDB raw schema)
                 └──▶ dbt_build   (run + test all models)

dbt packages (dbt_utils) are NOT installed here. `dbt deps` is a build/setup-time
concern, not an orchestration step: resolving packages at runtime is fragile
under a distributed executor (the deps and build tasks can land on different
workers with separate filesystems). For this POC they are installed once at
container startup (see docker-compose.yml); in production they are resolved in
CI and shipped inside the deploy artifact, with package-lock.yml committed.

dbt and the raw-load script run from an isolated venv (/opt/airflow/dbt_venv,
created in docker-compose.yml) so dbt's dependencies never clash with Airflow's
and a single DuckDB version touches the warehouse file.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag
from airflow.operators.bash import BashOperator
from airflow.sensors.external_task import ExternalTaskSensor

DBT_BIN = "/opt/airflow/dbt_venv/bin/dbt"
PY_BIN = "/opt/airflow/dbt_venv/bin/python"
DBT_DIR = "/opt/airflow/dbt"
LOAD_SCRIPT = "/opt/airflow/dags/scripts/load_raw.py"


@dag(
    dag_id="warehouse_transform",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "owner": "data-platform",
    },
    tags=["silver", "gold", "dbt", "medallion"],
    doc_md="""
## Warehouse Transform DAG

Loads raw bronze JSONL into DuckDB and runs the dbt project (silver staging,
intermediate PIT join, gold marts) with tests. Waits for `bronze_ingest` on the
same `logical_date`.
""",
)
def warehouse_transform():

    wait_for_bronze = ExternalTaskSensor(
        task_id="wait_for_bronze",
        external_dag_id="bronze_ingest",
        external_task_id=None,         # wait for the whole DAG
        execution_delta=timedelta(0),  # same logical_date
        mode="reschedule",             # release the worker slot while polling
        timeout=3600,
        poke_interval=30,
    )

    load_raw = BashOperator(
        task_id="load_raw",
        bash_command=f"{PY_BIN} {LOAD_SCRIPT} --date {{{{ ds }}}}",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {DBT_DIR} && {DBT_BIN} build "
            f"--profiles-dir {DBT_DIR} --target dev"
        ),
    )

    wait_for_bronze >> load_raw >> dbt_build


warehouse_transform()
