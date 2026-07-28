# Databricks notebook source
# MAGIC %md
# MAGIC ## **Data insert**

# COMMAND ----------

#Caminho do volume dos arquivos
display(dbutils.fs.ls("/Volumes/workspace/recrutamento/recrutamento_volume"))

# COMMAND ----------

#Leitura da base group
df_group = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load("dbfs:/Volumes/workspace/recrutamento/recrutamento_volume/abi_bus_case1_beverage_channel_group_20210726.csv")

#display(df_group) #<- desmarque se quiser ver

# COMMAND ----------

#Criando as tabelas que serão utilizados no projeto
df_group.write.format("delta").mode("overwrite").saveAsTable("recrutamento_raw.group")