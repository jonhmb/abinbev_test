# Databricks notebook source
# MAGIC %md
# MAGIC ## **Data insert**

# COMMAND ----------

#Caminho do volume dos arquivos
display(dbutils.fs.ls("/Volumes/workspace/recrutamento/recrutamento_volume"))

# COMMAND ----------

#Leitura da base sales
df_sales = spark.read.format("csv").option("header", "true").option("inferSchema", "true").option("sep", "\t").option("encoding", "UTF-16").load("dbfs:/Volumes/workspace/recrutamento/recrutamento_volume/abi_bus_case1_beverage_sales_20210726.csv")

#Renomear a coluna "$ Volume" para usd_volume para facilitar a leitura e gravação
df_sales = df_sales.withColumnRenamed("$ Volume", "usd_volume")

#display(df_sales) #<- desmarque se quiser ver

# COMMAND ----------

#Criando as tabelas que serão utilizados no projeto
df_sales.write.format("delta").mode("overwrite").saveAsTable("recrutamento_raw.sales")