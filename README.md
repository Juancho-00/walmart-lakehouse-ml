# Walmart Lakehouse + ML

Pipeline end-to-end de ingeniería de datos con un modelo de ML al final, basado en el tutorial *WALMART Data Engineering End-To-End Project* de Ansh Lamba.

## Stack

```
Neon Postgres ──► Databricks Free Edition (Bronze · Delta · Unity Catalog) ◄── AWS S3 (reseñas)
                        │
                        ▼
                dbt (Silver / Gold) ──► Airflow en Docker (DAG diario) ──► ML con MLflow
```

## Estructura

```
ingestion/            scripts de carga a Neon y S3
databricks/notebooks/ notebooks de ingesta Bronze
dbt/                  proyecto dbt (Silver, Gold, snapshots)
airflow/dags/         DAGs de orquestación
ml/                   modelado y experimentos MLflow
docs/                 diagramas y notas
src/walmart_lakehouse_ml/ paquete Python compartido
data/                 datos locales (ignorado por git)
```

## Fases

- [ ] 0. Setup (en curso)
- [ ] 1. Ingesta Bronze
- [ ] 2. dbt Silver
- [ ] 3. dbt Gold
- [ ] 4. Orquestación con Airflow
- [ ] 4b. Ingesta de reseñas desde AWS S3
- [ ] 5. ML + MLflow
- [ ] 6. README final, LinkedIn y portafolio

## Instalación

```powershell
uv sync
Copy-Item .env.example .env   # luego rellena tus credenciales en .env
```

## Licencia

Este proyecto está bajo la licencia MIT. Consulta el archivo [LICENSE](LICENSE).
