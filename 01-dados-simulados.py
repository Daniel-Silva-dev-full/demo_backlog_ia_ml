# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %run ./00_config

# COMMAND ----------

import random
from datetime import date, timedelta

random.seed(42)
SISTEMAS = {"ERP": 1.3, "CRM": 1.1, "Portal": 1.0, "BI": 0.9, "Data Lake": 1.2}
AREAS = ["Financeiro", "Comercial", "RH", "Logística", "Marketing"]
TEXTOS = {
    "desenvolvimento": [
        "Criar novo dashboard de indicadores no {s}",
        "Desenvolver integração entre {s} e sistema externo",
        "Implementar nova funcionalidade de aprovação no {s}",
        "Construir pipeline para ingerir uma nova fonte no {s}"],
    "sustentacao": [
        "Erro no processamento diário do {s}, investigar causa raiz",
        "Relatório do {s} apresenta valores divergentes",
        "Lentidão recorrente nas consultas do {s}",
        "Job noturno do {s} falhando de forma intermitente"],
    "fast60": [
        "Liberar acesso de um usuário ao {s}",
        "Reprocessar a carga de hoje no {s}",
        "Corrigir um texto em uma tela do {s}",
        "Desbloquear a senha de um usuário do {s}"],
}
PERFIL = {"desenvolvimento": ([3, 5, 8, 13, 21], 3.0),
          "sustentacao": ([1, 2, 3, 5, 8], 2.2),
          "fast60": ([1], 0.7)}

chamados, negocio, tecnica = [], [], []
hoje = date.today()
for i in range(1, 561):
    status = "Concluído" if i <= 450 else ("Em andamento" if i <= 456 else "Não iniciado")
    tipo = random.choices(list(TEXTOS), weights=[35, 50, 15])[0]
    sistema = random.choice(list(SISTEMAS))
    tamanhos, fator = PERFIL[tipo]
    tamanho = random.choice(tamanhos)
    risco = random.choice(FIBONACCI[:5])
    horas = round(max(0.25, tamanho * fator * SISTEMAS[sistema] * random.lognormvariate(0, 0.25)), 2)
    idade = random.randint(30, 365) if status == "Concluído" else random.randint(0, 90)
    gastas = horas if status == "Concluído" else (round(horas * 0.4, 2) if status == "Em andamento" else None)

    chamados.append((i, random.choice(TEXTOS[tipo]).format(s=sistema), sistema,
                     random.choice(AREAS), hoje - timedelta(days=idade), status, gastas))
    # parte do backlog fica sem avaliação
    pendente = status == "Não iniciado" and random.random() < 0.08
    negocio.append((i, None if pendente else random.choice(FIBONACCI),
                    None if pendente else random.choice(FIBONACCI)))
    tecnica.append((i, risco, tamanho))

def salvar(dados, schema, tabela):
    (spark.createDataFrame(dados, schema).write.mode("overwrite")
        .option("overwriteSchema", "true").saveAsTable(tabela))

salvar(chamados, "id_chamado INT, descricao STRING, sistema STRING, area STRING, "
       "data_abertura DATE, status STRING, horas_gastas DOUBLE", "bronze_chamados")
salvar(negocio, "id_chamado INT, valor_negocio INT, urgencia INT", "avaliacao_negocio")
salvar(tecnica, "id_chamado INT, risco_oportunidade INT, tamanho INT", "avaliacao_tecnica")

# COMMAND ----------

# Só aceita Fibonacci (vazio = ainda não avaliado)
lista = ",".join(map(str, FIBONACCI))
for tabela, colunas in {"avaliacao_negocio": ["valor_negocio", "urgencia"],
                        "avaliacao_tecnica": ["risco_oportunidade", "tamanho"]}.items():
    for c in colunas:
        spark.sql(f"ALTER TABLE {tabela} DROP CONSTRAINT IF EXISTS fib_{c}")
        spark.sql(f"ALTER TABLE {tabela} ADD CONSTRAINT fib_{c} CHECK ({c} IS NULL OR {c} IN ({lista}))")

# Correções humanas da IA e classificações já feitas (recomeçam do zero)
spark.sql("CREATE OR REPLACE TABLE classificacao_manual (id_chamado INT, tipo STRING)")
spark.sql("DROP TABLE IF EXISTS silver_classificacao")
