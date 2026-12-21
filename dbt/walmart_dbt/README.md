# walmart_dbt

Proyecto dbt Core + dbt-databricks que transforma `walmart.bronze` en `walmart.silver` (Databricks Free Edition, Unity Catalog).

## Modelos (`models/silver/`)

| Modelo | Grano | Materialización |
|---|---|---|
| `stg_customers`, `stg_stores`, `stg_products`, `stg_employees`, `stg_orders`, `stg_order_items` | 1 fila por PK | incremental `merge` (filtra por `_ingested_at`, deduplica con `qualify row_number()`) |
| `obt_sales` | 1 fila por `order_item_id` | `table` (generada con Jinja a partir de metadatos) |

## Tests

- Genéricos (`_silver_models.yml`): `unique` / `not_null` en PKs, `not_null` + `relationships` en FKs, `not_null` en métricas y `is_active`, `accepted_values` en `order_status` (error) y `payment_method` (warn).
- Singulares (`tests/`): completitud Bronze → Silver por PK y cuadre de filas y `sum(line_amount)` entre `obt_sales` y `stg_order_items`.

## Cómo correrlo

Requiere `~/.dbt/profiles.yml` con el perfil `walmart_dbt` (OAuth U2M contra el SQL warehouse). Ese archivo vive fuera del repo: no lleva credenciales a git.

```powershell
cd dbt/walmart_dbt
uv run dbt debug
uv run dbt source freshness
uv run dbt build -s models/silver
```
