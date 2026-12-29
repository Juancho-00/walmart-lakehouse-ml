# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import sys

# Limpia restos de importaciones mlflow fallidas previas en la sesión,
# que rompen la re-importación con un error de importación circular
for _clave in [k for k in list(sys.modules) if k == "mlflow" or k.startswith("mlflow.")]:
    del sys.modules[_clave]

import mlflow
from mlflow import MlflowClient

NOMBRE_MODELO = "walmart.ml.demanda_categoria"
TABLA_FEATURES = "walmart.gold.features_demanda"
TABLA_PRONOSTICO = "walmart.ml.pronostico_demanda"

mlflow.set_registry_uri("databricks-uc")

# Qué versión tiene hoy la etiqueta champion
version = MlflowClient().get_model_version_by_alias(NOMBRE_MODELO, "champion").version
modelo = mlflow.pyfunc.load_model(f"models:/{NOMBRE_MODELO}/{version}")
print(f"Usando la versión {version}")

# COMMAND ----------

por_predecir = spark.table(TABLA_FEATURES).where("unidades IS NULL").toPandas()
if por_predecir.empty:
    raise ValueError("No hay filas por predecir en features_demanda")

columnas = modelo.metadata.get_input_schema().input_names()

pronostico = por_predecir[["category", "fecha"]].copy()
pronostico["unidades_pronosticadas"] = modelo.predict(por_predecir[columnas])
pronostico["version_modelo"] = int(version)

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLA_PRONOSTICO} (
        category STRING,
        fecha DATE,
        unidades_pronosticadas DOUBLE,
        version_modelo BIGINT,
        generado_en TIMESTAMP
    )
""")

spark.createDataFrame(pronostico).createOrReplaceTempView("pronostico_nuevo")

spark.sql(f"""
    MERGE INTO {TABLA_PRONOSTICO} AS destino
    USING pronostico_nuevo AS origen
        ON  destino.category = origen.category
        AND destino.fecha = origen.fecha
    WHEN MATCHED THEN UPDATE SET
        unidades_pronosticadas = origen.unidades_pronosticadas,
        version_modelo = origen.version_modelo,
        generado_en = current_timestamp()
    WHEN NOT MATCHED THEN INSERT
        (category, fecha, unidades_pronosticadas, version_modelo, generado_en)
    VALUES
        (origen.category, origen.fecha, origen.unidades_pronosticadas,
         origen.version_modelo, current_timestamp())
""")

print(spark.table(TABLA_PRONOSTICO).orderBy("fecha", "category").toPandas().to_string(index=False))
