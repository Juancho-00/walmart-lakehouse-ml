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

- [x] 0. Setup
- [x] 1. Ingesta Bronze
- [x] 2. dbt Silver
- [ ] 3. dbt Gold
- [ ] 4. Orquestación con Airflow
- [ ] 4b. Ingesta de reseñas desde AWS S3
- [ ] 5. ML + MLflow
- [ ] 6. README final, LinkedIn y portafolio

## Decisiones de diseño — Silver

- **Modelos `stg_` incrementales con `merge`** (`unique_key` = PK de cada tabla). El filtro incremental usa `_ingested_at` (tiempo de procesamiento), no `updated_timestamp`, para no perder filas por la ventana de relectura de Bronze.
- **Deduplicación** antes del `merge` con `qualify row_number() over (partition by <pk> order by updated_timestamp desc, _ingested_at desc, _batch_id desc) = 1`: así el `MERGE` recibe una sola fila por llave.
- **Los inactivos no se borran**: se marcan con `is_active` (boolean desde `Y`/`N`). El historial de cambios queda para los snapshots SCD2 (Fase 3).
- **Dinero en `decimal`** (nunca `double`), con la misma precisión que el origen en Neon.
- **OBT `obt_sales`** en `walmart.silver`, con grano 1 fila por `order_item_id`, materializada como `table` y generada con metadatos Jinja + `ref()`.
  - **Sin `total_amount`**: es un monto de cabecera que se repetiría en cada línea. El total por pedido se calcula en Gold desde `stg_orders`.
  - **Sin `employees`**: `orders` no tiene `employee_id`, y unir por `store_id` multiplicaría las filas (~10x).
- **Calidad**: tests `unique`/`not_null` en PKs, `not_null` + `relationships` en FKs, `accepted_values`, y tests singulares de completitud Bronze → Silver y de cuadre de `obt_sales` contra `stg_order_items`.
- **Limitación conocida**: los *hard deletes* en Neon no se propagan, porque no hay CDC.

## Instalación

```powershell
uv sync
Copy-Item .env.example .env   # luego rellena tus credenciales en .env
```

## Licencia

Este proyecto está bajo la licencia MIT. Consulta el archivo [LICENSE](LICENSE).
