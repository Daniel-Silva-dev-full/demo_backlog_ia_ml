# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %run ./00_config

# COMMAND ----------

import json

ROTULOS = json.dumps({
    "desenvolvimento": "Criar algo novo ou ampliar funcionalidade: dashboard, integração, pipeline, feature",
    "sustentacao": "Investigar e corrigir problema em algo existente: erro, falha, lentidão, divergência",
    "fast60": "Tarefa operacional simples, resolvida em até 60 minutos: acesso, senha, reprocessar carga, ajuste de texto",
}, ensure_ascii=False)

spark.sql("""CREATE TABLE IF NOT EXISTS silver_classificacao
  (id_chamado INT, hash_descricao STRING, tipo_ia STRING, confianca DOUBLE)""")

# Grava primeiro em staging: a IA é chamada uma única vez
spark.sql(f"""
CREATE OR REPLACE TABLE stg_classificacao AS
SELECT id_chamado, hash_descricao,
       r:response[0].value::string AS tipo_ia,
       r:response[0].confidence_score::double AS confianca
FROM (
  SELECT c.id_chamado, sha2(c.descricao, 256) AS hash_descricao,
         ai_classify(c.descricao, '{ROTULOS}',
                     map('version', '2.1', 'enableConfidenceScores', 'true')) AS r
  FROM bronze_chamados c
  LEFT JOIN silver_classificacao s
    ON s.id_chamado = c.id_chamado AND s.hash_descricao = sha2(c.descricao, 256)
  WHERE s.id_chamado IS NULL OR s.tipo_ia IS NULL
)""")

spark.sql("""
MERGE INTO silver_classificacao t USING stg_classificacao s ON t.id_chamado = s.id_chamado
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *""")

# COMMAND ----------

display(spark.sql("SELECT tipo_ia, count(*) qtd, round(avg(confianca), 2) confianca FROM silver_classificacao GROUP BY ALL"))
