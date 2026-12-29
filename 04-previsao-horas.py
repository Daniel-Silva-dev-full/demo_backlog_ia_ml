# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %run ./00_config

# COMMAND ----------

import mlflow
import pandas as pd
from sklearn.compose import make_column_transformer
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OrdinalEncoder

CATEG = ["tipo", "sistema", "area"]
NUM = ["tamanho", "risco_oportunidade"]

hist = (spark.table("silver_chamados")
        .where("status = 'Concluído' AND horas_gastas > 0")
        .orderBy("data_abertura", "id_chamado").toPandas())

# Validação temporal
corte = int(len(hist) * 0.8)
treino, teste = hist.iloc[:corte], hist.iloc[corte:]

def novo_modelo(quantil):
    prep = make_column_transformer(
        (OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1), CATEG),
        remainder="passthrough")
    return make_pipeline(prep, HistGradientBoostingRegressor(
        loss="quantile", quantile=quantil, max_depth=4, learning_rate=0.05,
        max_iter=250, random_state=42))

with mlflow.start_run(run_name="previsao_horas"):
    mae = mean_absolute_error(
        teste.horas_gastas,
        novo_modelo(0.5).fit(treino[CATEG + NUM], treino.horas_gastas).predict(teste[CATEG + NUM]))
    mediana = treino.groupby(["tipo", "tamanho"]).horas_gastas.median().rename("base")
    base = teste.join(mediana, on=["tipo", "tamanho"])["base"].fillna(treino.horas_gastas.median())
    mae_base = mean_absolute_error(teste.horas_gastas, base)
    cobertura = (teste.horas_gastas.values <= novo_modelo(0.8).fit(
        treino[CATEG + NUM], treino.horas_gastas).predict(teste[CATEG + NUM])).mean()
    mlflow.log_metrics({"mae": mae, "mae_base": mae_base, "cobertura_p80": float(cobertura)})

    modelos = {q: novo_modelo(q).fit(hist[CATEG + NUM], hist.horas_gastas) for q in (0.5, 0.8)}
    for q, m in modelos.items():
        mlflow.sklearn.log_model(m, f"modelo_p{int(q * 100)}", input_example=hist[CATEG + NUM].head(3))

print(f"MAE modelo: {mae:.2f} h | MAE base: {mae_base:.2f} h | cobertura P80: {cobertura:.0%}")

# COMMAND ----------

aberto = spark.table("gold_backlog").toPandas()
X = aberto[CATEG + NUM].copy()
X["tamanho"] = X["tamanho"].fillna(1)               # só ocorre em fast60
X["risco_oportunidade"] = X["risco_oportunidade"].fillna(1)

prev = aberto[["id_chamado"]].copy()
prev["horas_p50"] = modelos[0.5].predict(X).clip(0.25)
prev["horas_p80"] = pd.concat(
    [prev["horas_p50"], pd.Series(modelos[0.8].predict(X), index=prev.index)], axis=1).max(axis=1)
spark.createDataFrame(prev.round(2)).write.mode("overwrite").saveAsTable("gold_previsao")
