# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Ingesta Incremental a Capa Bronze (`walmart_source` → `walmart.bronze`)
# MAGIC
# MAGIC Este notebook extrae de forma incremental las tablas operacionales desde PostgreSQL (Neon) utilizando marcas de agua (*watermarks*) y las almacena en tablas Delta dentro de la capa Bronze de Unity Catalog.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS walmart.bronze._control_ingesta (
# MAGIC   -- 1 Qué tabla es? (Identificador único de la tabla origen)
# MAGIC   tabla_origen STRING NOT NULL,
# MAGIC
# MAGIC   -- 2 Watermark - Nota: se usa TIMESTAMP porque en Neon es TIMESTAMPNTZ
# MAGIC   ultima_marca_agua TIMESTAMP_NTZ,
# MAGIC
# MAGIC   -- 3 Auditoría (Cuándo corrió y cuántas filas trajo?)
# MAGIC   ultima_ejecucion TIMESTAMP NOT NULL,
# MAGIC   filas_ingresadas BIGINT,
# MAGIC   estado STRING NOT NULL
# MAGIC )
# MAGIC USING DELTA
# MAGIC COMMENT 'Log de ingesta Bronze: una fila por tabla y ejecución. Watermark = MAX(ultima_marca_agua) WHERE estado = OK';
# MAGIC
# MAGIC ALTER TABLE walmart.bronze._control_ingesta DROP CONSTRAINT IF EXISTS chk_estado;
# MAGIC ALTER TABLE walmart.bronze._control_ingesta
# MAGIC   ADD CONSTRAINT chk_estado CHECK (estado IN ('OK', 'FALLIDO'));

# COMMAND ----------

# Configuración

import uuid
from pyspark.sql import functions as F

# Orden por legibilidad: dimensiones primero, luego hechos
TABLAS = ["stores", "products", "customers", "employees", "orders", "order_items"]
VENTANA_MIN = 5  # minutos de relectura para transacciones en vuelo
ESQUEMA_BRONZE = "walmart.bronze"
TABLA_CONTROL = f"{ESQUEMA_BRONZE}._control_ingesta"

# Conexión a Neon (se lee una sola vez, no por tabla)
NEON_HOST = dbutils.secrets.get(scope="neon", key="host")
JDBC_URL = f"jdbc:postgresql://{NEON_HOST}:5432/walmart_source?sslmode=require"
JDBC_USER = dbutils.secrets.get(scope="neon", key="user")
JDBC_PASSWORD = dbutils.secrets.get(scope="neon", key="password")

# COMMAND ----------

# Funciones

def obtener_marca_agua(tabla: str, ventana_min: int = 0):
    """MAX(ultima_marca_agua) OK de la tabla, menos la ventana. 1900-01-01 si no hay historial."""
    return spark.sql(f"""
        SELECT COALESCE(MAX(ultima_marca_agua), TIMESTAMP_NTZ '1900-01-01')
               - INTERVAL {ventana_min} MINUTES AS marca_agua
        FROM {TABLA_CONTROL}
        WHERE tabla_origen = '{tabla}' AND estado = 'OK'
    """).first()["marca_agua"]


def registrar_control(tabla: str, marca_agua, filas, estado: str) -> None:
    """Inserta una fila en el log de control. None se guarda como NULL."""
    marca_sql = f"TIMESTAMP_NTZ '{marca_agua}'" if marca_agua is not None else "NULL"
    filas_sql = str(filas) if filas is not None else "NULL"
    spark.sql(f"""
        INSERT INTO {TABLA_CONTROL}
            (tabla_origen, ultima_marca_agua, ultima_ejecucion, filas_ingresadas, estado)
        VALUES ('{tabla}', {marca_sql}, current_timestamp(), {filas_sql}, '{estado}')
    """)


def ingestar_tabla(tabla: str) -> dict:
    """Ingesta incremental Neon → Bronze de una tabla. Nunca lanza excepción: devuelve el resultado."""
    tabla_destino = f"{ESQUEMA_BRONZE}.{tabla}"
    batch_id = str(uuid.uuid4())

    try:
        # 1) Marca de agua con ventana
        marca_agua = obtener_marca_agua(tabla, VENTANA_MIN)

        # 2) Lectura JDBC con pushdown
        query_neon = f"SELECT * FROM public.{tabla} WHERE updated_timestamp >= '{marca_agua}'"
        df = (
            spark.read.format("jdbc")
            .option("url", JDBC_URL)
            .option("query", query_neon)
            .option("user", JDBC_USER)
            .option("password", JDBC_PASSWORD)
            .option("preferTimestampNTZ", "true")
            .load()
        )

        # 3) Columnas de auditoría
        df_bronze = (
            df.withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source_table", F.lit(tabla))
              .withColumn("_batch_id", F.lit(batch_id))
        )

        # 4) Escritura en Bronze
        (
            df_bronze.write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(tabla_destino)
        )

        # 5) Métricas desde Delta (no vuelve a leer Neon)
        m = spark.sql(f"""
            SELECT COUNT(*) AS filas, MAX(updated_timestamp) AS nueva_marca
            FROM {tabla_destino}
            WHERE _batch_id = '{batch_id}'
        """).first()
        filas, nueva_marca = m["filas"], m["nueva_marca"]

        # 6) Lote vacío: conservar la última marca OK real (sin ventana)
        if nueva_marca is None:
            nueva_marca = obtener_marca_agua(tabla, 0)

        # 7) Registrar OK (siempre DESPUÉS de escribir)
        registrar_control(tabla, nueva_marca, filas, "OK")
        print(f"OK       {tabla:<12} {filas:>8,} filas | marca de agua: {nueva_marca}")
        return {"tabla": tabla, "estado": "OK", "filas": filas,
                "marca_agua": str(nueva_marca), "error": None}

    except Exception as e:
        print(f"FALLIDO  {tabla:<12} {e}")
        try:
            registrar_control(tabla, None, None, "FALLIDO")
        except Exception as e_ctrl:
            print(f"   No se pudo registrar FALLIDO en control: {e_ctrl}")
        return {"tabla": tabla, "estado": "FALLIDO", "filas": None,
                "marca_agua": None, "error": str(e)[:500]}

# COMMAND ----------

resultados = [ingestar_tabla(t) for t in TABLAS]

display(spark.createDataFrame(
    resultados,
    schema="tabla string, estado string, filas long, marca_agua string, error string",
))

fallidas = [r["tabla"] for r in resultados if r["estado"] == "FALLIDO"]
if fallidas:
    raise RuntimeError(f"Ingesta Bronze con fallos en: {', '.join(fallidas)}")
