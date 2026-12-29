# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %run ./00_config

# COMMAND ----------

import numpy as np
import pandas as pd

dbutils.widgets.text("pessoas", "5")
dbutils.widgets.text(
    "feriados",
    "2027-01-01,2027-03-26,2027-04-21,2027-05-01,2027-09-07,2027-10-12,2027-11-02,2027-11-15,2027-11-20,2027-12-25"
)
PESSOAS = int(dbutils.widgets.get("pessoas"))
FERIADOS = [d.strip() for d in dbutils.widgets.get("feriados").split(",") if d.strip()]

hoje = spark.sql("SELECT current_date()").first()[0]
inicio = np.busday_offset(np.datetime64(hoje), 1, roll="backward", holidays=FERIADOS)

def dia_util(n):
    return np.busday_offset(inicio, int(n), roll="forward", holidays=FERIADOS).astype(object)

def agendar(df, coluna):
    livres = [0.0] * PESSOAS          # horas já ocupadas
    saida = []
    for r in df.itertuples():
        horas = getattr(r, coluna)
        if r.status == "Em andamento":
            gastas = 0 if pd.isna(r.horas_gastas) else r.horas_gastas
            horas = max(horas - gastas, 1)
        p = livres.index(min(livres))
        ini, fim = livres[p], livres[p] + horas
        livres[p] = fim
        saida.append((p + 1, dia_util((ini + 1e-6) // HORAS_DIA),
                      dia_util((fim - 1e-6) // HORAS_DIA)))
    return saida

df = (spark.table("gold_backlog").join(spark.table("gold_previsao"), "id_chamado")
      .orderBy("posicao").toPandas())
provavel, conservador = agendar(df, "horas_p50"), agendar(df, "horas_p80")
df["pessoa"], df["data_inicio"], df["data_prevista"] = zip(*provavel)
df["data_conservadora"] = [c[2] for c in conservador]

cols = ["posicao", "id_chamado", "descricao", "area", "tipo", "status", "wsjf_ajustado",
        "horas_p50", "horas_p80", "pessoa", "data_inicio", "data_prevista",
        "data_conservadora", "revisar_classificacao"]
agenda = spark.createDataFrame(df[cols])
agenda.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_agenda")

# Foto diária para acompanhar mudanças de posição
spark.sql("""CREATE TABLE IF NOT EXISTS gold_agenda_historico
  (data_foto DATE, id_chamado BIGINT, posicao BIGINT, data_prevista DATE)""")
spark.sql("DELETE FROM gold_agenda_historico WHERE data_foto = current_date()")
spark.sql("""INSERT INTO gold_agenda_historico
  SELECT current_date(), id_chamado, posicao, data_prevista FROM gold_agenda""")

display(agenda.orderBy("posicao"))
