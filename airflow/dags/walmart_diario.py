import os
from datetime import timedelta

import pendulum
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

DBT = "/opt/dbt-venv/bin/dbt"
DBT_DIR = "/opt/airflow/dbt/walmart_dbt"

avisar_fallo = SmtpNotifier(
    to=os.environ["ALERTAS_DESTINO"],
    subject="[Airflow] Falló {{ dag.dag_id }} en {{ ti.task_id }}",
    html_content="""
    <p>El DAG <b>{{ dag.dag_id }}</b> falló en la tarea <b>{{ ti.task_id }}</b>.</p>
    <p>Corrida: {{ run_id }}</p>
    <p><a href="{{ ti.log_url }}">Ver el log</a> (con Airflow encendido)</p>
    """,
)


def tarea_databricks(task_id: str, env_var_job_id: str) -> DatabricksRunNowOperator:
    return DatabricksRunNowOperator(
        task_id=task_id,
        databricks_conn_id="databricks_default",
        job_id=os.environ[env_var_job_id],
        retries=1,
        retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(minutes=30),
    )


def tarea_dbt(task_id: str, comando: str) -> BashOperator:
    return BashOperator(task_id=task_id, cwd=DBT_DIR, bash_command=f"{DBT} {comando}")


@dag(
    schedule="0 9 * * *",  # todos los días a las 9:00 AM (hora Colombia)
    start_date=pendulum.datetime(2026, 12, 23, tz="America/Bogota"),
    catchup=False,
    max_active_runs=1,
    on_failure_callback=avisar_fallo,
    tags=["walmart"],
)
def walmart_diario():
    bronze = tarea_databricks("bronze", "DATABRICKS_BRONZE_JOB_ID")
    bronze_reviews = tarea_databricks(
        "bronze_reviews", "DATABRICKS_REVIEWS_JOB_ID")

    freshness = tarea_dbt("freshness", "source freshness")
    silver = tarea_dbt(
        "silver", "build --select path:models/silver --indirect-selection buildable")
    snapshots = tarea_dbt(
        "snapshots", "build --select resource_type:snapshot --indirect-selection buildable")
    gold = tarea_dbt(
        "gold", "build --select path:models/gold --indirect-selection buildable")
    pronostico = tarea_databricks("pronostico", "DATABRICKS_FORECAST_JOB_ID")

    [bronze, bronze_reviews] >> freshness >> silver >> snapshots >> gold >> pronostico


walmart_diario()
