# Walmart Lakehouse + ML

Pipeline end-to-end de ingeniería de datos con un modelo de ML al final, basado en el tutorial *WALMART Data Engineering End-To-End Project* de Ansh Lamba.

## Arquitectura

![Diagrama de arquitectura: Postgres y S3, Databricks, dbt y Airflow](docs/walmart-lakehouse-ml.png)

> Vista general del diseño. En la implementación, la ingesta desde Postgres es incremental por watermark (sin CDC) y `dim_employees` no se conecta al fact. S3, Airflow y ML corresponden a fases posteriores.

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
```

## Fases

- [x] 0. Setup
- [x] 1. Ingesta Bronze
- [x] 2. dbt Silver
- [x] 3. dbt Gold
- [ ] 4. Orquestación con Airflow
- [ ] 4b. Ingesta de reseñas desde AWS S3
- [ ] 5. ML + MLflow
- [ ] 6. README final, LinkedIn y portafolio

## Decisiones de diseño — Silver

- **Modelos `stg_` incrementales con `merge`** (`unique_key` = PK de cada tabla). El filtro incremental usa `_ingested_at` (tiempo de procesamiento), no `updated_timestamp`, para no perder filas por la ventana de relectura de Bronze.
- **Deduplicación** antes del `merge` con `qualify row_number() over (partition by <pk> order by updated_timestamp desc, _ingested_at desc, _batch_id desc) = 1`: así el `MERGE` recibe una sola fila por llave.
- **Los inactivos no se borran**: se marcan con `is_active` (boolean desde `Y`/`N`). El historial de cambios se guarda en los snapshots SCD2 de Gold.
- **Dinero en `decimal`** (nunca `double`), con la misma precisión que el origen en Neon.
- **OBT `obt_sales`** en `walmart.silver`, con grano 1 fila por `order_item_id`, materializada como `table` y generada con metadatos Jinja + `ref()`.
  - **Sin `total_amount`**: es un monto de cabecera que se repetiría en cada línea. El total por pedido se obtiene sumando `line_amount` por `order_id` en `fact_sales`.
  - **Sin `employees`**: `orders` no tiene `employee_id`, y unir por `store_id` multiplicaría las filas (~10x).
- **Calidad**: tests `unique`/`not_null` en PKs, `not_null` + `relationships` en FKs, `accepted_values`, y tests singulares de completitud Bronze → Silver y de cuadre de `obt_sales` contra `stg_order_items`.
- **Limitación conocida**: los *hard deletes* en Neon no se propagan, porque no hay CDC.

## Decisiones de diseño — Gold

- **Esquema estrella** en `walmart.gold`: `fact_sales` con `dim_customers`, `dim_products` y `dim_stores`. `dim_employees` es independiente, porque el origen no registra quién hizo cada venta.
- **Dimensiones SCD2** con snapshots de dbt (`strategy: timestamp`), alimentadas por modelos `ephemeral` que leen de `stg_`. La versión vigente tiene `dbt_valid_to = 9999-12-31`.
- **`fact_sales`**, grano 1 fila por `order_item_id`. Cada llave (`*_key`) es el `dbt_scd_id` de la versión vigente al momento del pedido, con intervalo semiabierto `[valid_from, valid_to)`.
- **Primera versión vigente desde 1900-01-01**: muchos pedidos son anteriores a la primera versión conocida de su cliente o producto, y sin esta regla se quedarían sin dimensión.
- **Se conservan todos los estados de pedido** (`Cancelled` y `Returned` incluidos). Cada métrica filtra al consultar.
- **`salary` no llega a Gold**, por ser información confidencial.
- **Calidad**: una sola versión vigente por llave, versiones sin huecos ni solapes, integridad entre fact y dimensiones, y cuadre de filas y ventas contra `stg_order_items`.
- **Limitaciones conocidas**: el historial empieza en el primer snapshot; varios cambios entre dos corridas se guardan como uno solo; hay pedidos sintéticos con fecha futura, cuya llave puede cambiar al reconstruir el fact.

## Instalación

```powershell
uv sync
Copy-Item .env.example .env   # luego rellena tus credenciales en .env
```

## Licencia

Este proyecto está bajo la licencia MIT. Consulta el archivo [LICENSE](LICENSE).
