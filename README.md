# Walmart Lakehouse + ML

Pipeline de datos de punta a punta: lleva las ventas desde Postgres hasta un esquema estrella en Databricks, integra reseñas desde S3 y cada día pronostica la demanda por categoría.

- **Pipeline completo y programado.** Un DAG de Airflow coordina 7 tareas, desde la ingesta hasta el pronóstico, en unos 6 minutos y medio.
- **Se detiene antes de guardar un dato malo, y avisa.** Si falla un test en Silver, el historial de las dimensiones y Gold no se tocan, y llega un correo con la tarea que falló.
- **Modelo elegido con evidencia.** Con estos datos, un promedio de 28 días igualó a modelos más complejos, así que ese quedó en uso. Un control simulado comprobó que el código sí aprende cuando hay un patrón.

`Python` · `SQL` · `Databricks` · `Delta Lake` · `Unity Catalog` · `dbt` · `Airflow` · `Docker` · `AWS S3` · `PostgreSQL (Neon)` · `MLflow` · `scikit-learn`

## Arquitectura

![Diagrama de arquitectura: Postgres y S3, Databricks, dbt y Airflow](docs/walmart-lakehouse-ml.png)

> Vista general del diseño.

| Capa   | Qué hace                                                                       | Herramienta                             |
| ------ | ------------------------------------------------------------------------------ | --------------------------------------- |
| Bronze | Guarda los datos como llegan, solo lo nuevo en cada corrida                    | Jobs de Databricks (JDBC y Auto Loader) |
| Silver | Limpia, quita duplicados y prueba los datos                                    | dbt                                     |
| Gold   | Esquema estrella con historial SCD2: `fact_sales`, con 30,021 líneas de pedido | dbt (snapshots y modelos)               |
| ML     | Pronostica las unidades de hoy por categoría                                   | MLflow y scikit-learn                   |

![DAG con las 7 tareas en verde, de bronze a pronostico](docs/airflow-dag-pronostico.png)

## Qué pasa cuando algo falla

Hice fallar a propósito un test de Silver. Los snapshots y Gold no se ejecutaron: un dato malo no habría llegado al historial.

![Silver falla; snapshots y gold no se ejecutan](docs/airflow-fallo-silver.png)

Tras corregirlo, la corrida se recuperó desde Silver, sin repetir la ingesta.

![Las 5 tareas en verde después de la recuperación](docs/airflow-recuperado.png)

> Las capturas son de la primera versión del DAG, con 5 tareas. La alerta por correo se agregó después y se probó con un DAG temporal que falla a propósito.

## Resultados del modelo

Con los datos reales, ningún modelo supera a un promedio simple: el dataset es simulado y sus ventas son casi aleatorias. Para comprobar que el límite está en los datos y no en el código, evalué los mismos modelos con un **control simulado** que tiene un patrón semanal y anual conocido. Ahí Poisson reduce el error un 26% frente a la mejor baseline.

| Método                           | MAE con datos reales | MAE con control simulado |
| -------------------------------- | -------------------- | ------------------------ |
| Promedio de 28 días (`champion`) | **9.48**             | 6.23                     |
| Promedio histórico               | 9.50                 | 8.42                     |
| Poisson (`challenger`)           | 9.54                 | **4.45**                 |
| Gradient boosting                | 9.58                 | 4.60                     |
| Mismo día de la semana anterior  | 13.14                | 6.05                     |

MAE = error medio en unidades por categoría y día. Es el promedio de 4 ventanas consecutivas de 28 días (del 8 de septiembre al 28 de diciembre de 2026). Los métodos se comparan dentro de cada columna: el control también tiene menos ruido.

## Qué agregué al tutorial

El proyecto parte del tutorial [_WALMART Data Engineering End-To-End Project_](https://youtu.be/ZEE-jNAthB0) de Ansh Lamba. Sobre esa base agregué:

- La fase de ML: features en dbt, comparación de modelos, registro en MLflow y pronóstico diario.
- Tests en Gold: cuadre contra el origen, integridad entre el fact y las dimensiones, y versiones SCD2 sin solapes.
- La alerta por correo y la prueba de fallo y recuperación.
- Un service principal con permisos mínimos para que Airflow se conecte a Databricks, con los secretos fuera del repo.

## Estructura

```
ingestion/            carga a Neon y generador de reseñas
databricks/notebooks/ notebooks de ingesta Bronze
dbt/                  proyecto dbt (Silver, Gold, snapshots)
airflow/              imagen Docker, compose y DAG diario
ml/                   entrenamiento, registro en MLflow y pronóstico diario
docs/                 diagramas y notas
src/walmart_lakehouse_ml/ paquete Python compartido
```

## Instalación

```powershell
uv sync
Copy-Item .env.example .env   # luego rellena tus credenciales en .env
```

Para correr dbt, consulta [dbt/walmart_dbt/README.md](dbt/walmart_dbt/README.md). Para levantar Airflow, [airflow/README.md](airflow/README.md).

## Decisiones de diseño

### Silver

- **Modelos `stg_` incrementales con `merge`** (`unique_key` = PK de cada tabla). El filtro incremental usa `_ingested_at` (tiempo de procesamiento), no `updated_timestamp`, para no perder filas por la ventana de relectura de Bronze.
- **Deduplicación** antes del `merge` con `qualify row_number() over (partition by <pk> order by updated_timestamp desc, _ingested_at desc, _batch_id desc) = 1`: así el `MERGE` recibe una sola fila por llave.
- **Los inactivos no se borran**: se marcan con `is_active` (boolean desde `Y`/`N`). El historial de cambios se guarda en los snapshots SCD2 de Gold.
- **Dinero en `decimal`** (nunca `double`), con la misma precisión que el origen en Neon.
- **OBT `obt_sales`** en `walmart.silver`, con grano 1 fila por `order_item_id`, materializada como `table` y generada con metadatos Jinja + `ref()`.
  - **Sin `total_amount`**: es un monto de cabecera que se repetiría en cada línea. El total por pedido se obtiene sumando `line_amount` por `order_id` en `fact_sales`.
  - **Sin `employees`**: `orders` no tiene `employee_id`, y unir por `store_id` multiplicaría las filas (~10x).
- **Calidad**: tests `unique`/`not_null` en PKs, `not_null` + `relationships` en FKs, `accepted_values`, y tests singulares de completitud Bronze → Silver y de cuadre de `obt_sales` contra `stg_order_items`.
- **Limitación conocida**: los _hard deletes_ en Neon no se propagan, porque no hay CDC.

### Gold

- **Esquema estrella** en `walmart.gold`: `fact_sales` con `dim_customers`, `dim_products` y `dim_stores`. `dim_employees` es independiente, porque el origen no registra quién hizo cada venta.
- **Dimensiones SCD2** con snapshots de dbt (`strategy: timestamp`), alimentadas por modelos `ephemeral` que leen de `stg_`. La versión vigente tiene `dbt_valid_to = 9999-12-31`.
- **`fact_sales`**, grano 1 fila por `order_item_id`. Cada llave (`*_key`) es el `dbt_scd_id` de la versión vigente al momento del pedido, con intervalo semiabierto `[valid_from, valid_to)`.
- **Primera versión vigente desde 1900-01-01**: muchos pedidos son anteriores a la primera versión conocida de su cliente o producto, y sin esta regla se quedarían sin dimensión.
- **Se conservan todos los estados de pedido** (`Cancelled` y `Returned` incluidos). Cada métrica filtra al consultar.
- **`salary` no llega a Gold**, por ser información confidencial.
- **Calidad**: una sola versión vigente por llave, versiones sin huecos ni solapes, integridad entre fact y dimensiones, y cuadre de filas y ventas contra `stg_order_items`.
- **Limitaciones conocidas**: el historial empieza en el primer snapshot; varios cambios entre dos corridas se guardan como uno solo; hay pedidos sintéticos con fecha futura, cuya llave puede cambiar al reconstruir el fact.

### Reseñas desde S3

`S3 (raw/reviews/) → Auto Loader → bronze.reviews → silver.stg_reviews`

- **Datos sintéticos y reproducibles**: el tutorial no publica su archivo, así que `ingestion/generate_reviews.py` genera las reseñas con semilla fija y sobre compras reales del dataset. `reviews_2026-12-21.csv` se preparó aparte para probar un archivo tardío.
- **Sin claves de AWS**: Unity Catalog asume un rol de IAM con credenciales temporales y _external ID_. El rol solo puede listar y leer `raw/reviews/`, y la credencial también es de solo lectura en Databricks.
- **Ingesta incremental por archivo**, con Auto Loader y `availableNow`. Una marca de agua por fecha obligaría a releer todos los CSV y perdería los archivos que llegan tarde.
- **Bronze guarda todo como texto** y conserva cada versión. Los tipos se aplican en Silver con `try_cast`: un valor inválido queda nulo y lo detecta un test, sin detener la carga.
- **Una versión antigua no reemplaza a una más reciente**: el `merge` de `stg_reviews` solo actualiza si `updated_timestamp` es igual o posterior (`matched_condition`).
- **Job propio, en paralelo con el de Neon**: si falla S3, se reintenta sin repetir la otra ingesta.
- **Limitaciones conocidas**: si la ingesta de reseñas falla, Silver y Gold no se actualizan ese día (se prefirió un único corte de datos). Las reseñas todavía no llegan a Gold. Un archivo que se sobrescribe con el mismo nombre no se vuelve a cargar.

**Prueba con un archivo tardío**: el DAG cargó solo sus 3 filas, agregó las 2 reseñas nuevas y conservó la versión corregida de la tercera.

![DAG con bronze y bronze_reviews en paralelo y las 6 tareas en verde](docs/airflow-dag-resenas.png)

### Orquestación

DAG `walmart_diario`, todos los días a las 9:00 (America/Bogota):

`[bronze, bronze_reviews] → freshness → silver → snapshots → gold → pronostico`

- **Airflow coordina y Databricks procesa**: la ingesta y el pronóstico corren como Jobs serverless y dbt usa el SQL warehouse. Por eso basta `LocalExecutor`, sin Redis ni workers.
- **dbt en un entorno virtual aparte** dentro de la imagen: `dbt-databricks` y Airflow 3.4.1 requieren versiones incompatibles de `pydantic`.
- **`dbt build` por capa**: si falla un test de Silver, no corren los snapshots ni Gold. Es clave en SCD2, porque una versión errónea quedaría guardada en el historial.
- **`--indirect-selection buildable`**: cada test corre una sola vez, cuando sus tablas ya están actualizadas.
- **Freshness sobre `_control_ingesta`**: mide la última ingesta correcta de cada tabla.
- **Solo reintentan los Jobs de Databricks** (ingesta y pronóstico): repetir un test que falló por datos solo gastaría cuota.
- **Service principal con OAuth M2M** y permisos limitados: solo lectura en Bronze y sin acceso a las credenciales de Neon. Los secretos viven fuera del repo.
- **Alerta por correo cuando falla la corrida**: va en el DAG y no en cada tarea, para recibir un solo aviso por corrida, con la tarea que falló y el enlace a su log.
- **Limitaciones conocidas**: el DAG solo corre con la PC y Docker encendidos. Si están apagados no hay corrida, y tampoco alerta. En producción haría falta un servidor siempre activo y un monitor externo.

### ML

`gold.demanda_diaria → gold.features_demanda → modelo champion → ml.pronostico_demanda`

**Problema**: pronosticar las unidades que se venderán hoy en cada categoría, con las ventas hasta ayer.

Los resultados están en [Resultados del modelo](#resultados-del-modelo).

- **`champion` = promedio de 28 días**: ante un empate técnico, gana la opción más simple, barata y fácil de mantener.
- **Validación temporal**: cada ventana entrena con el pasado y evalúa los días siguientes. Una división al azar filtraría información del futuro.
- **Sin fuga de datos**: las features solo usan días anteriores al que se predice. Un test de dbt lo comprueba recalculando dos de ellas por otro camino.
- **Mismas fórmulas para entrenar y predecir**: `features_demanda` incluye la fila del próximo día, con `unidades` nulas.
- **No se usa el estado del pedido**: solo se conoce el actual, no el que tenía en cada fecha.
- **Modelos en Unity Catalog con alias**: `champion` y `challenger` comparten la misma firma. Cambiar de modelo es mover la etiqueta, sin tocar el código.
- **A diario solo se predice**. Se reentrena a mano, cuando hay features nuevas o crece el error.
- **`MERGE` por categoría y fecha**: un reintento no duplica pronósticos. Cada fila guarda la versión del modelo que la generó.
- **Limitaciones conocidas**: las ventas del dataset terminan el 1 de enero de 2027. Después, el DAG seguirá en verde, pero repetirá el pronóstico del 2 de enero. El error de los pronósticos diarios todavía no se mide de forma automática.

## Autor

**Juan Pablo Quintero**, Data Engineer | Analytics Engineer
[Portafolio](https://juancho-00.github.io) · [LinkedIn](https://www.linkedin.com/in/juan-quintero-/) · [GitHub](https://github.com/Juancho-00)

## Licencia

Este proyecto está bajo la licencia MIT. Consulta el archivo [LICENSE](LICENSE).
