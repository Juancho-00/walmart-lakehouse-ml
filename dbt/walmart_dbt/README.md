# walmart_dbt

Proyecto dbt Core + dbt-databricks que transforma `walmart.bronze` en `walmart.silver` y `walmart.gold` (Databricks Free Edition, Unity Catalog).

## Silver (`models/silver/`)

| Modelo | Grano | Materialización |
|---|---|---|
| `stg_customers`, `stg_stores`, `stg_products`, `stg_employees`, `stg_orders`, `stg_order_items` | 1 fila por PK | incremental `merge` (filtra por `_ingested_at`, deduplica con `qualify row_number()`) |
| `stg_reviews` | 1 fila por `review_id` | incremental `merge`; una versión antigua no reemplaza a una más reciente (`matched_condition`) |
| `obt_sales` | 1 fila por `order_item_id` | `table` (generada con Jinja a partir de metadatos) |

## Gold (`models/gold/`, `snapshots/`)

| Recurso | Grano | Materialización |
|---|---|---|
| `eph_customers`, `eph_products`, `eph_stores`, `eph_employees` | 1 fila por PK | `ephemeral` |
| `dim_customers`, `dim_products`, `dim_stores`, `dim_employees` | 1 fila por versión | snapshot SCD2 |
| `fact_sales` | 1 fila por `order_item_id` | `table` |
| `demanda_diaria` | 1 fila por categoría y día terminado, sin huecos | `table` |
| `features_demanda` | 1 fila por categoría y día, más la del próximo día por predecir | `table` |

> No borres las tablas `dim_*`: su historial no se recupera al volver a ejecutar dbt.

## Tests

- Genéricos (`_silver_models.yml`): `unique` / `not_null` en PKs, `not_null` + `relationships` en FKs, `not_null` en métricas y `is_active`, `accepted_values` en `order_status` y `rating` (error) y en `payment_method` (warn).
- Singulares (`tests/`): completitud Bronze → Silver por PK y cuadre de filas y `sum(line_amount)` entre `obt_sales` y `stg_order_items`.
- Genéricos de Gold (`_gold_models.yml` y `snapshots/*.yml`): `unique` / `not_null` en `order_item_id` y `dbt_scd_id`, una sola versión vigente por llave natural, y `not_null` + `relationships` en las llaves de `fact_sales`.
- Singulares de Gold (`tests/`): `assert_fact_sales_matches_order_items` (filas y `sum(line_amount)`) y `assert_dimensiones_scd2_sin_solapes` (sin huecos ni solapes entre versiones).
- De ML (en Gold): grano único por categoría y fecha en `features_demanda`, y `assert_features_demanda_sin_fuga`, que comprueba que las features solo usan días anteriores.

## Freshness

`dbt source freshness` lee `max(ultima_ejecucion)` de `walmart.bronze._control_ingesta` con `estado = 'OK'` (`loaded_at_query` en `_source_bronze.yml`). Avisa a las 26 horas sin una ingesta correcta y falla a las 50.

## Cómo correrlo

Requiere `~/.dbt/profiles.yml` con el perfil `walmart_dbt` (OAuth U2M contra el SQL warehouse). Ese archivo vive fuera del repo: no lleva credenciales a git.

```powershell
cd dbt/walmart_dbt
uv run dbt debug
uv run dbt source freshness
uv run dbt build
```

En Airflow, dbt usa otro perfil: `airflow/dbt_profiles/profiles.yml`, con un service principal (OAuth M2M) y las credenciales en variables de entorno. Consulta [airflow/README.md](../../airflow/README.md).
