import os
from datetime import timedelta

import pendulum
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

DBT = "/opt/dbt-venv/bin/dbt"
DBT_DIR = "/opt/airflow/dbt/walmart_dbt"


def tarea_dbt(task_id: str, comando: str) -> BashOperator:
    return BashOperator(task_id=task_id, cwd=DBT_DIR, bash_command=f"{DBT} {comando}")


@dag(
    schedule="0 9 * * *",  # todos los días a las 9:00 AM (hora Colombia)
    start_date=pendulum.datetime(2026, 12, 23, tz="America/Bogota"),
    catchup=False,
    max_active_runs=1,
    tags=["walmart"],
)
def walmart_diario():
    bronze = DatabricksRunNowOperator(
        task_id="bronze",
        databricks_conn_id="databricks_default",
        job_id=os.environ["DATABRICKS_BRONZE_JOB_ID"],
        retries=1,
        retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(minutes=30),
    )
    freshness = tarea_dbt("freshness", "source freshness")
    silver = tarea_dbt(
        "silver", "build --select path:models/silver --indirect-selection buildable")
    snapshots = tarea_dbt(
        "snapshots", "build --select resource_type:snapshot --indirect-selection buildable")
    gold = tarea_dbt(
        "gold", "build --select path:models/gold --indirect-selection buildable")

    bronze >> freshness >> silver >> snapshots >> gold


walmart_diario()
