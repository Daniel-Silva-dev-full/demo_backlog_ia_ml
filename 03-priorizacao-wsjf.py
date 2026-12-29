# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC #### `WSJF = (valor + urgência + risco/oportunidade) / tamanho`

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE silver_chamados AS
WITH base AS (
  SELECT c.*, n.valor_negocio, n.urgencia, t.risco_oportunidade, t.tamanho,
         s.tipo_ia, s.confianca, m.tipo AS tipo_manual,
         datediff(current_date(), c.data_abertura) AS idade_dias
  FROM bronze_chamados c
  LEFT JOIN avaliacao_negocio n USING (id_chamado)
  LEFT JOIN avaliacao_tecnica t USING (id_chamado)
  LEFT JOIN silver_classificacao s USING (id_chamado)
  LEFT JOIN classificacao_manual m USING (id_chamado)
)
SELECT *,
  CASE
    WHEN tipo_manual IS NOT NULL THEN tipo_manual
    WHEN tipo_ia = 'fast60' AND (coalesce(tamanho, 1) > 2 OR coalesce(confianca, 0) < {CONFIANCA_MINIMA})
      THEN 'sustentacao'
    ELSE coalesce(tipo_ia, 'sustentacao')
  END AS tipo,
  tipo_manual IS NULL AND (tipo_ia IS NULL OR coalesce(confianca, 0) < {CONFIANCA_MINIMA}
    OR (tipo_ia = 'fast60' AND coalesce(tamanho, 1) > 2)) AS revisar_classificacao,
  round((valor_negocio + urgencia + risco_oportunidade) / tamanho, 2) AS wsjf
FROM base""")

spark.sql("""
CREATE OR REPLACE TABLE gold_backlog AS
WITH aberto AS (
  SELECT *, round(wsjf * (1 + least(idade_dias / 90, 1) * 0.5), 2) AS wsjf_ajustado,
    CASE WHEN status = 'Em andamento' THEN 0 WHEN tipo = 'fast60' THEN 1 ELSE 2 END AS faixa
  FROM silver_chamados
  WHERE status <> 'Concluído'
    AND (status = 'Em andamento' OR tipo = 'fast60' OR wsjf IS NOT NULL)
)
SELECT row_number() OVER (ORDER BY faixa,
         CASE WHEN faixa = 2 THEN wsjf_ajustado END DESC,
         data_abertura, id_chamado) AS posicao, *
FROM aberto""")

spark.sql("""
CREATE OR REPLACE VIEW vw_pendentes_avaliacao AS
SELECT id_chamado, descricao, area, valor_negocio, urgencia, risco_oportunidade, tamanho
FROM silver_chamados
WHERE status = 'Não iniciado' AND tipo <> 'fast60' AND wsjf IS NULL""")

# COMMAND ----------

display(spark.table("gold_backlog").orderBy("posicao").limit(20))
