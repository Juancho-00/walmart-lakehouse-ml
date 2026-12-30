# Airflow

Airflow 3.4.1 en Docker con `LocalExecutor`. Ejecuta el DAG `walmart_diario` todos los días a las 9:00 (America/Bogota).

## DAG `walmart_diario`

| Tarea | Qué hace |
|---|---|
| `bronze` | Lanza el Job de Databricks `walmart_bronze_ingesta` y espera a que termine (1 reintento) |
| `bronze_reviews` | En paralelo con `bronze`: lanza el Job `walmart_bronze_reviews`, que carga las reseñas desde S3 (1 reintento) |
| `freshness` | `dbt source freshness` |
| `silver` | `dbt build` de `models/silver` |
| `snapshots` | `dbt build` de los snapshots SCD2 |
| `gold` | `dbt build` de `models/gold` |
| `pronostico` | Lanza el Job `walmart_ml_pronostico`, que predice la demanda con el modelo `champion` (1 reintento) |

Si una tarea falla, las siguientes no se ejecutan y llega un solo correo por corrida, con la tarea que falló.

## Archivos

| Archivo | Para qué |
|---|---|
| `Dockerfile` | Imagen de Airflow con dbt en `/opt/dbt-venv` |
| `requirements.txt` | Provider de Databricks para Airflow |
| `requirements-dbt.txt` | Versiones de dbt (las mismas de `uv.lock`) |
| `docker-compose.yaml` | Compose oficial de Airflow, sin Redis ni workers |
| `dbt_profiles/profiles.yml` | Perfil de dbt con variables de entorno, sin secretos |
| `airflow.env.example` | Plantilla del archivo de secretos |

## Requisitos en Databricks

- Tres Jobs, sin horario ni reintentos propios:
  - `walmart_bronze_ingesta`, con el notebook `01_bronze_ingesta`.
  - `walmart_bronze_reviews`, con el notebook `02_bronze_reviews`. Necesita la external location `ext_s3_reviews`.
  - `walmart_ml_pronostico`, con el notebook `ml/02_predecir_demanda`. Antes hay que ejecutar una vez `ml/01_entrenar_demanda`, que registra el modelo.
- Service principal con un secreto OAuth y estos permisos:

| Dónde | Permiso |
|---|---|
| Workspace | `Databricks SQL access` |
| Los tres Jobs | `Can Manage Run` |
| SQL warehouse | `Can use` |
| Catálogo `walmart` | `USE CATALOG` |
| `walmart.bronze` | `USE SCHEMA`, `SELECT` |
| `walmart.silver` y `walmart.gold` | `USE SCHEMA`, `SELECT`, `MODIFY`, `CREATE TABLE`, `MANAGE` |

`MANAGE` permite que dbt reemplace tablas creadas por otro usuario.

## Cómo levantarlo (Windows)

1. Copia `airflow.env.example` a `%USERPROFILE%\.walmart\airflow.env` y rellena los valores. Para las alertas necesitas una [contraseña de aplicación de Google](https://support.google.com/accounts/answer/185833), escrita sin espacios.
2. Genera las dos claves de Airflow:

   ```powershell
   uv run python -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"   # FERNET_KEY
   uv run python -c "import secrets;print(secrets.token_hex(32))"                                  # JWT_SECRET
   ```

3. Construye y arranca:

   ```powershell
   cd airflow
   Set-Content .env "AIRFLOW_UID=50000"
   docker compose build
   docker compose up -d
   docker compose ps
   ```

4. Entra a http://localhost:8080 (usuario y contraseña por defecto: `airflow`; solo se accede desde tu PC) y activa el DAG.

> Al activarlo, Airflow lanza la última corrida programada que ya pasó. No pulses también **Trigger**.

## Operación

- **Recuperar una corrida fallida**: corrige la causa y usa **Clear** con **Downstream** en la tarea que falló. No repite las anteriores.
- **Apagar sin perder el historial**: `docker compose down`. Con `-v` se borran la base de datos y los logs de Airflow.
- **No compartas la salida de `docker compose config`**: imprime los secretos.
- **El secreto OAuth caduca**: genera uno nuevo antes de esa fecha, actualiza `airflow.env` y ejecuta `docker compose up -d`.
- **Si no llega una alerta**: busca `Callback failed` en los logs de `airflow-dag-processor`, que es quien envía el correo. Si cambias la contraseña de tu cuenta de Google, la de aplicación deja de servir y hay que crear otra.
