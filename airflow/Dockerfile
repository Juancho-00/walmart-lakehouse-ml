FROM apache/airflow:3.4.1-python3.12

USER root
RUN mkdir -p /opt/dbt-venv && chown airflow:0 /opt/dbt-venv

USER airflow
COPY requirements.txt requirements-dbt.txt /tmp/

# Airflow: respeta las versiones oficiales
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt"

# dbt: entorno aislado
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt