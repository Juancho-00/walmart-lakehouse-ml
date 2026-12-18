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
# MAGIC   -- 2 Watermark - Nota: se usa TIMESTAMP porque en Neon es TIMESTAMPTZ
# MAGIC   ultima_marca_agua TIMESTAMP_NTZ,
# MAGIC
# MAGIC   -- 3 Auditoría (Cuándo corrió y cuántas filas trajo?)
# MAGIC   ejecutado_en TIMESTAMP NOT NULL,
# MAGIC   filas_ingresadas BIGINT,
# MAGIC   estado STRING NOT NULL
# MAGIC )
# MAGIC USING DELTA
# MAGIC COMMENT 'Log de ejecuciones de la ingesta Bronze: una fila por tabla y ejecución. Watermark = MAX(marca_agua) WHERE estado = OK';
# MAGIC
# MAGIC ALTER TABLE walmart.bronze._control_ingesta DROP CONSTRAINT IF EXISTS chk_estado;
# MAGIC ALTER TABLE walmart.bronze._control_ingesta
# MAGIC   ADD CONSTRAINT chk_estado CHECK (estado IN ('OK', 'FALLIDO'));

# COMMAND ----------

# Obtener la marca de agua con ventana de relectura

tabla = "stores"
ventana_min = 5 # Ventana de seguridad en minutos

query_control = f"""
SELECT COALESCE(MAX(ultima_marca_agua), TIMESTAMP_NTZ '1900-01-01')
       - INTERVAL {ventana_min} MINUTES AS marca_agua
FROM walmart.bronze._control_ingesta
WHERE tabla_origen = '{tabla}'
  AND estado = 'OK'
"""

marca_agua = spark.sql(query_control).first()["marca_agua"]
print(f"Marca de agua para {tabla}: {marca_agua}")


# COMMAND ----------

# Lectura JDBC con pushdown desde Neon
# Credenciales desde Databricks Secrets
NEON_HOST = "ep-falling-mouse-bddfoyup.c-8.us-east-2.aws.neon.tech"  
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

print(f"Total de filas leídas: {df.count()}")
