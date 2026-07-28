# Databricks notebook source
# MAGIC %md
# MAGIC

# COMMAND ----------

#importações
from pyspark.sql import functions as F

# COMMAND ----------

df = spark.table("recrutamento_analytics.martech_slide5_req1")

display(df) #mostra o df 

#dado consegue ser agrupado ou transformado
df.groupBy("TRADE_CHNL_DESC").count().orderBy(F.desc("count")).show() #agrupando
df = df.withColumn("BRAND_NM", F.expr("REPLACE (BRAND_NM, '', '_')")) #transformando