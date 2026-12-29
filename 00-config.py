# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("catalogo", "workspace")
dbutils.widgets.text("schema", "demo_backlog")
CATALOGO = dbutils.widgets.get("catalogo")
SCHEMA = dbutils.widgets.get("schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{SCHEMA}")
spark.sql(f"USE {CATALOGO}.{SCHEMA}")

FIBONACCI = [1, 2, 3, 5, 8, 13, 21]
HORAS_DIA = 8
CONFIANCA_MINIMA = 0.70
