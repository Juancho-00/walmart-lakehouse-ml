# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
from mlflow import MlflowClient
import numpy as np
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.pipeline import make_pipeline
from sklearn.linear_model import PoissonRegressor
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.compose import make_column_transformer
import mlflow
import pandas as pd
from sklearn.metrics import mean_absolute_error

spark.sql("CREATE SCHEMA IF NOT EXISTS walmart.ml")
datos = spark.table("walmart.gold.features_demanda").toPandas()
datos["fecha"] = pd.to_datetime(datos["fecha"])
historia = datos[datos["unidades"].notna()]

print(historia["fecha"].min(), historia["fecha"].max(), len(historia))

# COMMAND ----------

N_VENTANAS = 4
DIAS_PRUEBA = 28


def crear_ventanas(df):
    """Devuelve pares (entrenamiento, prueba) en orden cronológico."""
    ultimo_dia = df["fecha"].max()
    for i in range(N_VENTANAS, 0, -1):
        inicio = ultimo_dia - pd.Timedelta(days=DIAS_PRUEBA * i - 1)
        fin = inicio + pd.Timedelta(days=DIAS_PRUEBA - 1)
        entrenamiento = df[df["fecha"] < inicio]
        prueba = df[df["fecha"].between(inicio, fin)]
        yield entrenamiento, prueba


for entrenamiento, prueba in crear_ventanas(historia):
    print(
        f"Entrena hasta {entrenamiento['fecha'].max():%Y-%m-%d} | "
        f"prueba {prueba['fecha'].min():%Y-%m-%d} a {prueba['fecha'].max():%Y-%m-%d} "
        f"({len(prueba)} filas)"
    )

# COMMAND ----------

LINEAS_BASE = ["promedio_historico",
               "promedio_28_dias", "unidades_hace_7_dias"]

resultados = []
for numero, (_, prueba) in enumerate(crear_ventanas(historia), start=1):
    for columna in LINEAS_BASE:
        mae = mean_absolute_error(prueba["unidades"], prueba[columna])
        resultados.append({"ventana": numero, "metodo": columna, "mae": mae})

tabla = pd.DataFrame(resultados).pivot(
    index="metodo", columns="ventana", values="mae")
tabla["promedio"] = tabla.mean(axis=1)
print(tabla.sort_values("promedio").round(2))

# COMMAND ----------


CATEGORICAS = ["category", "dia_semana"]
NUMERICAS = [
    "unidades_hace_1_dia", "unidades_hace_7_dias",
    "promedio_7_dias", "promedio_28_dias", "promedio_historico",
]
FEATURES = CATEGORICAS + NUMERICAS


def crear_modelo(nombre):
    preparar = make_column_transformer(
        (OneHotEncoder(handle_unknown="ignore", sparse_output=False), CATEGORICAS),
        (StandardScaler(), NUMERICAS),
    )
    modelos = {
        "poisson": PoissonRegressor(alpha=1.0, max_iter=500),
        "gradient_boosting": HistGradientBoostingRegressor(
            loss="poisson", max_depth=3, learning_rate=0.05, max_iter=100, random_state=42
        ),
    }
    return make_pipeline(preparar, modelos[nombre])

# COMMAND ----------


mlflow.autolog(disable=True)  # registramos solo lo que elegimos
mlflow.set_experiment("/Shared/walmart_ml")

MODELOS = ["poisson", "gradient_boosting"]


def predecir(metodo, entrenamiento, prueba):
    if metodo in LINEAS_BASE:
        return prueba[metodo]
    modelo = crear_modelo(metodo)
    modelo.fit(entrenamiento[FEATURES], entrenamiento["unidades"])
    return modelo.predict(prueba[FEATURES])


def comparar(df, origen):
    """Evalúa cada método en las mismas ventanas y guarda un run por método."""
    resumen = {}
    for metodo in LINEAS_BASE + MODELOS:
        with mlflow.start_run(run_name=f"{origen}_{metodo}"):
            mlflow.log_params({
                "metodo": metodo,
                "origen": origen,
                "ventanas": N_VENTANAS,
                "dias_prueba": DIAS_PRUEBA,
            })
            errores = []
            for numero, (entrenamiento, prueba) in enumerate(crear_ventanas(df), start=1):
                prediccion = predecir(metodo, entrenamiento, prueba)
                mae = mean_absolute_error(prueba["unidades"], prediccion)
                mlflow.log_metric("mae_ventana", mae, step=numero)
                errores.append(mae)
            resumen[metodo] = sum(errores) / len(errores)
            mlflow.log_metric("mae", resumen[metodo])
    return pd.Series(resumen, name="mae").sort_values()


resultado_real = comparar(historia, "real")
print(resultado_real.round(2))

# COMMAND ----------


PESO_DIA = {1: 1.10, 2: 0.85, 3: 0.85, 4: 0.90,
            5: 1.00, 6: 1.20, 7: 1.35}  # 1 = domingo


def simular_demanda(demanda, semilla=42):
    """Mismas fechas y categorías, pero con un patrón semanal y anual conocido."""
    azar = np.random.default_rng(semilla)
    control = demanda[["category", "fecha"]].copy()
    peso_dia = (control["fecha"].dt.dayofweek + 1).mod(7).add(1).map(PESO_DIA)
    ola_anual = 1 + 0.20 * \
        np.sin(2 * np.pi * control["fecha"].dt.dayofyear / 365)
    patron = peso_dia * ola_anual
    esperado = demanda["unidades"].mean() * patron / patron.mean()
    control["unidades"] = azar.poisson(esperado)
    return control


def crear_features(demanda):
    """Las mismas fórmulas que features_demanda.sql, en pandas."""
    df = demanda.sort_values(["category", "fecha"]).reset_index(drop=True)
    ventas = df.groupby("category")["unidades"]
    df["dia_semana"] = (df["fecha"].dt.dayofweek + 1).mod(7).add(1)
    df["unidades_hace_1_dia"] = ventas.shift(1)
    df["unidades_hace_7_dias"] = ventas.shift(7)
    df["promedio_7_dias"] = ventas.transform(
        lambda s: s.shift(1).rolling(7).mean())
    df["promedio_28_dias"] = ventas.transform(
        lambda s: s.shift(1).rolling(28).mean())
    df["promedio_historico"] = ventas.transform(
        lambda s: s.shift(1).expanding().mean())
    return df[df.groupby("category").cumcount() >= 28]

# COMMAND ----------


demanda = spark.table("walmart.gold.demanda_diaria").toPandas()
demanda["fecha"] = pd.to_datetime(demanda["fecha"])
demanda = demanda.sort_values(["category", "fecha"]).reset_index(drop=True)

# Las fórmulas de pandas deben dar lo mismo que las de dbt
orden = ["category", "fecha"]
en_pandas = crear_features(demanda).sort_values(orden)[
    NUMERICAS + ["dia_semana"]]
en_dbt = historia.sort_values(orden)[NUMERICAS + ["dia_semana"]]
assert np.allclose(en_pandas.astype(float), en_dbt.astype(
    float)), "pandas y dbt no coinciden"

control = simular_demanda(demanda)
spark.createDataFrame(control).write.mode(
    "overwrite").saveAsTable("walmart.ml.demanda_control")

print(comparar(crear_features(control), "control").round(2))

# COMMAND ----------


NOMBRE_MODELO = "walmart.ml.demanda_categoria"
mlflow.set_registry_uri("databricks-uc")
ejemplo = historia[FEATURES].head()


class Promedio28Dias(mlflow.pyfunc.PythonModel):
    """La predicción es el promedio de los últimos 28 días, que ya viene como feature."""

    def predict(self, context, model_input, params=None):
        return model_input["promedio_28_dias"].to_numpy()


with mlflow.start_run(run_name="registro_promedio_28_dias"):
    mlflow.log_params({"metodo": "promedio_28_dias", "origen": "real"})
    mlflow.log_metric("mae", resultado_real["promedio_28_dias"])
    campeon = mlflow.pyfunc.log_model(
        name="modelo",
        python_model=Promedio28Dias(),
        input_example=ejemplo,
        registered_model_name=NOMBRE_MODELO,
    )

with mlflow.start_run(run_name="registro_poisson"):
    modelo_final = crear_modelo("poisson").fit(
        historia[FEATURES], historia["unidades"])
    mlflow.log_params({"metodo": "poisson", "origen": "real"})
    mlflow.log_metric("mae", resultado_real["poisson"])
    retador = mlflow.sklearn.log_model(
        modelo_final,
        name="modelo",
        input_example=ejemplo,
        registered_model_name=NOMBRE_MODELO,
    )

cliente = MlflowClient()
cliente.set_registered_model_alias(
    NOMBRE_MODELO, "champion", campeon.registered_model_version)
cliente.set_registered_model_alias(
    NOMBRE_MODELO, "challenger", retador.registered_model_version)

# COMMAND ----------

por_predecir = datos[datos["unidades"].isna()].sort_values("category")
pronostico = por_predecir[["category", "fecha"]].copy()

for alias in ["champion", "challenger"]:
    modelo = mlflow.pyfunc.load_model(f"models:/{NOMBRE_MODELO}@{alias}")
    pronostico[alias] = modelo.predict(por_predecir[FEATURES]).round(1)

print(pronostico.to_string(index=False))
