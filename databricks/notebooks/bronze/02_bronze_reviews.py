# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS walmart.bronze.checkpoints;

# COMMAND ----------

import uuid
from pyspark.sql import functions as F

RUTA_ORIGEN = "s3://walmart-lakehouse-lion-2026/raw/reviews/"
CHECKPOINT = "/Volumes/walmart/bronze/checkpoints/reviews"
TABLA_DESTINO = "walmart.bronze.reviews"
TABLA_CONTROL = "walmart.bronze._control_ingesta"
BATCH_ID = str(uuid.uuid4())

ESQUEMA = """
    review_id STRING, order_item_id STRING, rating STRING,
    review_text STRING, review_timestamp STRING, updated_timestamp STRING
"""

df = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("escape", '"')
    .option("rescuedDataColumn", "_rescued_data")
    .schema(ESQUEMA)
    .load(RUTA_ORIGEN)
)

# COMMAND ----------

df_bronze = (
    df.withColumn("_ingested_at", F.current_timestamp())
      .withColumn("_source_table", F.lit("s3_reviews"))
      .withColumn("_batch_id", F.lit(BATCH_ID))
      .withColumn("_source_file", F.col("_metadata.file_path"))
)

try:
    query = (
        df_bronze.writeStream
        .option("checkpointLocation", CHECKPOINT)
        .trigger(availableNow=True)
        .toTable(TABLA_DESTINO)
    )
    query.awaitTermination()
    estado_corrida = "OK"
    mensaje_error = None
except Exception as e:
    estado_corrida = "FALLIDO"
    mensaje_error = str(e)[:500]
    print(f"Error en la ingesta de reviews: {mensaje_error}")


# COMMAND ----------

if estado_corrida == "OK":
    spark.sql(f"""
        INSERT INTO {TABLA_CONTROL}
            (tabla_origen, ultima_marca_agua, ultima_ejecucion, filas_ingresadas, estado)
        SELECT
            'reviews',
            MAX(try_cast(updated_timestamp AS TIMESTAMP_NTZ)),
            current_timestamp(),
            count_if(_batch_id = '{BATCH_ID}'),
            'OK'
        FROM {TABLA_DESTINO}
    """)
else:
    spark.sql(f"""
        INSERT INTO {TABLA_CONTROL}
            (tabla_origen, ultima_marca_agua, ultima_ejecucion, filas_ingresadas, estado)
        VALUES ('reviews', NULL, current_timestamp(), NULL, 'FALLIDO')
    """)
    raise RuntimeError(f"Fallo en la ingesta de reviews: {mensaje_error}")

