# Walmart Lakehouse + ML

Pipeline end-to-end de ingeniería de datos con un modelo de ML al final, basado en el tutorial *WALMART Data Engineering End-To-End Project* de Ansh Lamba.

## Arquitectura

![Diagrama de arquitectura: Postgres y S3, Databricks, dbt y Airflow](docs/walmart-lakehouse-ml.png)

> Vista general del diseño. En la implementación, la ingesta desde Postgres es incremental por watermark (sin CDC) y `dim_employees` no se conecta al fact. Las reseñas de S3 llegan hasta Silver, y ML corresponde a una fase posterior.

## Stack

```
Neon Postgres ──► Databricks Free Edition (Bronze · Delta · Unity Catalog) ◄── AWS S3 (reseñas)
                        │
                        ▼
                dbt (Silver / Gold) ──► Airflow en Docker (DAG diario) ──► ML con MLflow
```

## Estructura

```
ingestion/            carga a Neon y generador de reseñas
databricks/notebooks/ notebooks de ingesta Bronze
dbt/                  proyecto dbt (Silver, Gold, snapshots)
airflow/              imagen Docker, compose y DAG diario
ml/                   modelado y experimentos MLflow
docs/                 diagramas y notas
src/walmart_lakehouse_ml/ paquete Python compartido
```

## Fases

- [x] 0. Setup
- [x] 1. Ingesta Bronze
- [x] 2. dbt Silver
- [x] 3. dbt Gold
- [x] 4. Orquestación con Airflow
- [x] 4b. Ingesta de reseñas desde AWS S3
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

## Decisiones de diseño — Reseñas desde S3

`S3 (raw/reviews/) → Auto Loader → bronze.reviews → silver.stg_reviews`

- **Datos sintéticos y reproducibles**: el tutorial no publica su archivo, así que `ingestion/generate_reviews.py` genera las reseñas con semilla fija y sobre compras reales del dataset. `reviews_2026-12-21.csv` se preparó aparte para probar un archivo tardío.
- **Sin claves de AWS**: Unity Catalog asume un rol de IAM con credenciales temporales y *external ID*. El rol solo puede listar y leer `raw/reviews/`, y la credencial también es de solo lectura en Databricks.
- **Ingesta incremental por archivo**, con Auto Loader y `availableNow`. Una marca de agua por fecha obligaría a releer todos los CSV y perdería los archivos que llegan tarde.
- **Bronze guarda todo como texto** y conserva cada versión. Los tipos se aplican en Silver con `try_cast`: un valor inválido queda nulo y lo detecta un test, sin detener la carga.
- **Una versión antigua no reemplaza a una más reciente**: el `merge` de `stg_reviews` solo actualiza si `updated_timestamp` es igual o posterior (`matched_condition`).
- **Job propio, en paralelo con el de Neon**: si falla S3, se reintenta sin repetir la otra ingesta.
- **Limitaciones conocidas**: si la ingesta de reseñas falla, Silver y Gold no se actualizan ese día (se prefirió un único corte de datos). Las reseñas todavía no llegan a Gold. Un archivo que se sobrescribe con el mismo nombre no se vuelve a cargar.

**Prueba con un archivo tardío**: el DAG cargó solo sus 3 filas, agregó las 2 reseñas nuevas y conservó la versión corregida de la tercera.

![DAG con bronze y bronze_reviews en paralelo y las 6 tareas en verde](docs/airflow-dag-resenas.png)

## Decisiones de diseño — Orquestación

DAG `walmart_diario`, todos los días a las 9:00 (America/Bogota):

`[bronze, bronze_reviews] → freshness → silver → snapshots → gold`

- **Airflow coordina y Databricks procesa**: la ingesta corre como Job serverless y dbt usa el SQL warehouse. Por eso basta `LocalExecutor`, sin Redis ni workers.
- **dbt en un entorno virtual aparte** dentro de la imagen: `dbt-databricks` y Airflow 3.4.1 requieren versiones incompatibles de `pydantic`.
- **`dbt build` por capa**: si falla un test de Silver, no corren los snapshots ni Gold. Es clave en SCD2, porque una versión errónea quedaría guardada en el historial.
- **`--indirect-selection buildable`**: cada test corre una sola vez, cuando sus tablas ya están actualizadas.
- **Freshness sobre `_control_ingesta`**: mide la última ingesta correcta de cada tabla.
- **Solo Bronze reintenta**: repetir un test que falló por datos solo gastaría cuota.
- **Service principal con OAuth M2M** y permisos limitados: solo lectura en Bronze y sin acceso a las credenciales de Neon. Los secretos viven fuera del repo.
- **Limitaciones conocidas**: el DAG solo corre con la PC y Docker encendidos, y todavía no envía alertas cuando falla.

**Prueba de fallo**: con un test de Silver en error, el resto del pipeline no se ejecuta.

![Silver falla; snapshots y gold no se ejecutan](docs/airflow-fallo-silver.png)

Tras corregirlo, la corrida se recupera desde Silver, sin repetir la ingesta.

![Las 5 tareas en verde después de la recuperación](docs/airflow-recuperado.png)

## Instalación

```powershell
uv sync
Copy-Item .env.example .env   # luego rellena tus credenciales en .env
```

Para correr dbt, consulta [dbt/walmart_dbt/README.md](dbt/walmart_dbt/README.md). Para levantar Airflow, [airflow/README.md](airflow/README.md).

## Autor

**Juan Pablo Quintero**, Data Engineer | Analytics Engineer
[Portafolio](https://juancho-00.github.io) · [LinkedIn](https://www.linkedin.com/in/juan-quintero-/) · [GitHub](https://github.com/Juancho-00)

## Licencia

Este proyecto está bajo la licencia MIT. Consulta el archivo [LICENSE](LICENSE).
