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

# Obtener la marca de agua con ventana de relectura

tabla = "stores"
ventana_min = 5 # Ventana de seguridad en minutos

marca_agua = spark.sql(f"""
    SELECT COALESCE(MAX(ultima_marca_agua), TIMESTAMP_NTZ '1900-01-01')
           - INTERVAL {ventana_min} MINUTES AS marca_agua
    FROM walmart.bronze._control_ingesta
    WHERE tabla_origen = '{tabla}' AND estado = 'OK'
""").first()["marca_agua"]

print(f"Marca de agua para {tabla}: {marca_agua}")

# COMMAND ----------

# Lectura JDBC con pushdown desde Neon
# Credenciales desde Databricks Secrets
NEON_HOST = dbutils.secrets.get(scope="neon", key="host")
jdbc_url = f"jdbc:postgresql://{NEON_HOST}:5432/walmart_source?sslmode=require"
user = dbutils.secrets.get(scope="neon", key="user")
password = dbutils.secrets.get(scope="neon", key="password")

# Consulta con filtro pushdown
query_neon = f"SELECT * FROM public.{tabla} WHERE updated_timestamp >= '{marca_agua}'"

# Lectura
df = (
    spark.read.format("jdbc")
    .option("url", jdbc_url)
    .option("query", query_neon)
    .option("user", user)
    .option("password", password)
    .option("preferTimestampNTZ", "true")
    .load()
)

# Esquema
df.printSchema()

# COMMAND ----------

# Auditoría
import uuid
from pyspark.sql import functions as F

batch_id = str(uuid.uuid4())

df_bronze = (
    df.withColumn("_ingested_at", F.current_timestamp())
      .withColumn("_source_table", F.lit(tabla))
      .withColumn("_batch_id", F.lit(batch_id))
)
print(f"Batch ID: {batch_id}")

# COMMAND ----------

tabla_destino = f"walmart.bronze.{tabla}"
tabla_control = "walmart.bronze._control_ingesta"

try:
    # 1) Escribir en Bronze
    (
        df_bronze.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(tabla_destino)
    )

    # 2) Métricas desde Delta
    m = spark.sql(f"""
        SELECT COUNT(*) AS filas, MAX(updated_timestamp) AS nueva_marca
        FROM {tabla_destino}
        WHERE _batch_id = '{batch_id}'
    """).first()
    filas_ingresadas, nueva_marca_agua = m["filas"], m["nueva_marca"]

    # 3) Lote vacío: conservar la última marca OK real (sin ventana)
    if nueva_marca_agua is None:
        nueva_marca_agua = spark.sql(f"""
            SELECT COALESCE(MAX(ultima_marca_agua), TIMESTAMP_NTZ '1900-01-01')
            FROM {tabla_control}
            WHERE tabla_origen = '{tabla}' AND estado = 'OK'
        """).first()[0]

    # 4) Registrar OK (siempre DESPUÉS de escribir)
    spark.sql(f"""
        INSERT INTO {tabla_control}
            (tabla_origen, ultima_marca_agua, ultima_ejecucion, filas_ingresadas, estado)
        VALUES ('{tabla}', TIMESTAMP_NTZ '{nueva_marca_agua}',
                current_timestamp(), {filas_ingresadas}, 'OK')
    """)
    print(f"OK {tabla}: {filas_ingresadas:,} filas | marca de agua: {nueva_marca_agua}")

except Exception as e:
    print(f"Error en la ingesta de {tabla}: {e}")
    spark.sql(f"""
        INSERT INTO {tabla_control}
            (tabla_origen, ultima_marca_agua, ultima_ejecucion, filas_ingresadas, estado)
        VALUES ('{tabla}', NULL, current_timestamp(), NULL, 'FALLIDO')
    """)
    raise
