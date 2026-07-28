# Databricks notebook source
# MAGIC %md
# MAGIC ### Criando os schemas que serão utilizados no projeto

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.recrutamento")
spark.sql("CREATE VOLUME IF NOT EXISTS recrutamento.recrutamento_volume")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.recrutamento_raw")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.recrutamento_analytics")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.recrutamento_gold")

# COMMAND ----------

# # SE PRECISAR 
# spark.sql("DROP SCHEMA workspace.recrutamento CASCADE")
# spark.sql("DROP SCHEMA workspace.recrutamento_raw CASCADE")
# spark.sql("DROP SCHEMA workspace.recrutamento_analytics CASCADE")
# spark.sql("DROP SCHEMA workspace.recrutamento_gold CASCADE")