# Databricks notebook source
# MAGIC %md
# MAGIC ### Imports

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %md
# MAGIC ##### 1. What are the Top 3 Trade Groups (TRADE_GROUP_DESC) for each Region (Btlr_Org_LVL_C_Desc) in sales ($ Volume)?

# COMMAND ----------

#pegar as duas tabelas que irei trabalhar
fato_vendas = spark.table("recrutamento_analytics.martech_slide5_req2_fato1_sales")
dim_channel = spark.table("recrutamento_analytics.martech_slide5_req2_dim1_tradechnl")

#renomear para nao dar conflito com colunas de nomes iguais no join
fato_vendas = fato_vendas.withColumnRenamed("TRADE_CHNL_DESC", "old_TRADE_CHNL_DESC")

print(fato_vendas.count()) #contagem antes para confirmar se consta todos os dados
df_vendas_chnl = fato_vendas.join(dim_channel, fato_vendas.old_TRADE_CHNL_DESC == dim_channel.trade_chnl_id) #faz o join das dimensões
print(df_vendas_chnl.count()) #contagem depois para confirmar se consta todos os dados

#df_vendas_chnl.printSchema()

agrupando_regiao_group = (df_vendas_chnl.groupBy("Btlr_Org_LVL_C_Desc", "TRADE_GROUP_DESC").agg(F.sum("usd_volume").alias("total_usd_volume")))

#rank de vendas por região usando partiçao
window = Window.partitionBy("Btlr_Org_LVL_C_Desc").orderBy(F.desc("total_usd_volume"))

#numerando os tops pelo pelo window:
top_3 = agrupando_regiao_group.withColumn("rank", F.row_number().over(window))

#Filtrando o top 3
top_3 = top_3.filter("rank <= 3")

#Ordenando o top 3 pela região e rank
top_3 = top_3.orderBy("Btlr_Org_LVL_C_Desc","rank", descending=True)

#Agora preciso puxar o nome da região na dimensão região
top_3 = top_3.withColumnRenamed("Btlr_Org_LVL_C_Desc", "old_Btlr_Org_LVL_C_Desc")
dim_region = spark.table("recrutamento_analytics.martech_slide5_req2_dim2_region")
top_3 = top_3.join(dim_region, top_3.old_Btlr_Org_LVL_C_Desc == dim_region.region_id) #faz o join das dimensões

#Selecionar o que quero:
top_3 = top_3.select("Btlr_Org_LVL_C_Desc", "TRADE_GROUP_DESC", "total_usd_volume", "rank")

display(top_3)

top_3.write.format("delta").mode("overwrite").saveAsTable("recrutamento_gold.martech_slide6_req4_1")



# COMMAND ----------

# MAGIC %md
# MAGIC ##### 2. How much sales ($ Volume) each brand (BRAND_NM) achieved per month?

# COMMAND ----------

#pegar as duas tabelas que irei trabalhar
fato_vendas = spark.table("recrutamento_analytics.martech_slide5_req2_fato1_sales")
dim_brand = spark.table("recrutamento_analytics.martech_slide5_req2_dim3_brand")

#agrupando por mes ano e brand, e fazendo a soma do volume em $
volume_por_brand = fato_vendas.groupBy("YEAR", "MONTH", "BRAND_NM").sum("usd_volume")

volume_por_brand = volume_por_brand.withColumnRenamed("sum(usd_volume)", "total_usd_volume") #renomeando coluna

volume_por_brand = volume_por_brand.withColumnRenamed("BRAND_NM", "old_BRAND_NM") #renomeando para nao dar conflito no join 

volume_por_brand = volume_por_brand.join(dim_brand, volume_por_brand.old_BRAND_NM == dim_brand.brand_id) #faz o join dos dfs

volume_por_brand = volume_por_brand.select("BRAND_NM", "YEAR", "MONTH", "total_usd_volume") #selecionando o que quero

volume_por_brand = volume_por_brand.orderBy("BRAND_NM", "YEAR","MONTH", ascending=True) #ordenando por brand, ano e mes

display(volume_por_brand)

volume_por_brand.write.format("delta").mode("overwrite").saveAsTable("recrutamento_gold.martech_slide6_req4_2")


# COMMAND ----------

# MAGIC %md
# MAGIC ##### 3. Which are the lowest brand (BRAND_NM) in sales ($ Volume) for each region (Btlr_Org_LVL_C_Desc)?

# COMMAND ----------

#Começar somando volume total por brand e regiao:
fato_vendas = spark.table("recrutamento_analytics.martech_slide5_req2_fato1_sales")
dim_brand = spark.table("recrutamento_analytics.martech_slide5_req2_dim3_brand")
dim_region = spark.table("recrutamento_analytics.martech_slide5_req2_dim2_region")

#agrupando por brand e regiao e somando o colume
volume_por_brand_regiao = fato_vendas.groupBy("BRAND_NM", "Btlr_Org_LVL_C_Desc").sum("usd_volume")
volume_por_brand_regiao = volume_por_brand_regiao.withColumnRenamed("sum(usd_volume)", "total_usd_volume")

#particionar com window
window = Window.partitionBy("Btlr_Org_LVL_C_Desc").orderBy("total_usd_volume")

#numerando as top brand por regiao e filtrando a menor
menor_brand_por_regiao = volume_por_brand_regiao.withColumn("rank", F.row_number().over(window))
menor_brand_por_regiao = menor_brand_por_regiao.filter("rank = 1")

menor_brand_por_regiao = menor_brand_por_regiao.withColumnRenamed("Btlr_Org_LVL_C_Desc", "old_Btlr_Org_LVL_C_Desc")
menor_brand_por_regiao = menor_brand_por_regiao.withColumnRenamed("BRAND_NM", "old_BRAND_NM")
#Agora recuperar o nome das regiões e brands por join:
menor_brand_por_regiao = menor_brand_por_regiao.join(dim_region, menor_brand_por_regiao.old_Btlr_Org_LVL_C_Desc == dim_region.region_id)
menor_brand_por_regiao = menor_brand_por_regiao.join(dim_brand, menor_brand_por_regiao.old_BRAND_NM == dim_brand.brand_id)

#Selecionar o que quero:
menor_brand_por_regiao = menor_brand_por_regiao.select("BRAND_NM", "Btlr_Org_LVL_C_Desc", "total_usd_volume")

#Round(2) para ficar mais "amigável"
menor_brand_por_regiao = menor_brand_por_regiao.withColumn("total_usd_volume", F.expr("round(total_usd_volume, 2)")).orderBy("BRAND_NM")

display(menor_brand_por_regiao)

menor_brand_por_regiao.write.format("delta").mode("overwrite").saveAsTable("recrutamento_gold.martech_slide6_req4_3")
